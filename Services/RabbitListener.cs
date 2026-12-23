using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using NetworkMonitor.Objects.ServiceMessage;
using NetworkMonitor.Connection;
using NetworkMonitor.Processor.Services;
using System.Collections.Generic;
using System;
using System.Threading.Tasks;
using System.Threading;
using System.Linq;
using NetworkMonitor.Utils;
using NetworkMonitor.Utils.Helpers;
using NetworkMonitor.Objects.Repository.Helpers;
using NetworkMonitor.Security;
using Microsoft.Extensions.Logging;
namespace NetworkMonitor.Objects.Repository
{
    public interface IRabbitListener
    {
        ResultObj Connect(ProcessorConnectObj connectObj);
        ResultObj RemovePingInfos(ProcessorDataObj processorDataObj);
        Task<ResultObj> Init(ProcessorInitObj initObj);
        ResultObj AlertFlag(List<int> monitorPingInfoIds);
        ResultObj AlertSent(List<int> monitorIPIDs);
        Task<ResultObj> ResetAlerts(List<int> monitorIPIDs);
        Task<ResultObj> QueueDic(ProcessorQueueDicObj queueDicObj);
        Task<ResultObj> WakeUp();
        Task<ResultObj> ProcessorUserEvent(ProcessorUserEventObj processorUserEventObj);
        Task Shutdown();
        Task<ResultObj> Setup();
        Task<ResultObj> Setup(CancellationToken cancellationToken);
    }
    public class RabbitListener : RabbitListenerBase, IRabbitListener
    {
        //private string _appID;
        private IMonitorPingProcessor _monitorPingProcessor;
        private ICmdProcessorProvider _cmdProcessorProvider;
        private IConnectProvider _connectProvider;
        private IAuthKeySignatureVerifier _authKeySignatureVerifier;
        private readonly ISensitiveOperationGate _sensitiveOperationGate;
        private readonly ReplayGuard _replayGuard;
        private NetConnectConfig _netConfig;
        private System.Timers.Timer _pollingTimer;
        private TimeSpan _pollingInterval = TimeSpan.FromMinutes(1);
        private int _isPolling;


        public RabbitListener(IMonitorPingProcessor monitorPingProcessor, ILogger logger, NetConnectConfig netConnectConfig, LocalProcessorStates localProcessorStates, ICmdProcessorProvider cmdProcessorProvider, IConnectProvider connectProvider, IAuthKeySignatureVerifier? authKeySignatureVerifier = null, ISensitiveOperationGate? sensitiveOperationGate = null) : base(logger, DeriveSystemUrl(netConnectConfig), localProcessorStates as IRabbitListenerState)
        {
            _monitorPingProcessor = monitorPingProcessor;
            _cmdProcessorProvider = cmdProcessorProvider;
            _connectProvider = connectProvider;
            _sensitiveOperationGate = sensitiveOperationGate ?? new DisabledSensitiveOperationGate();
            _authKeySignatureVerifier = authKeySignatureVerifier ?? new AuthKeySignatureVerifier(logger, netConnectConfig);
            _replayGuard = new ReplayGuard();
            //_appID = monitorPingProcessor.AppID;
            _netConfig = netConnectConfig;
            _netConfig.OnSystemUrlChangedAsync += HandleSystemUrlChangedAsync;
            //Setup();
            // Set up the polling timer
            _pollingTimer = new System.Timers.Timer(_pollingInterval.TotalMilliseconds);
            _pollingTimer.Elapsed += OnPollingTimerElapsed;
            _pollingTimer.AutoReset = true;
            _pollingTimer.Start();
        }


        private void OnPollingTimerElapsed(object? sender, System.Timers.ElapsedEventArgs e)
        {
            _ = PollingTick();
        }

        private async Task PollingTick()
        {
            if (Interlocked.Exchange(ref _isPolling, 1) == 1)
            {
                _logger.LogDebug("PollingTick is already running; skipping overlapping tick.");
                return;
            }

            try
            {
                var processorConnectObj = new ProcessorConnectObj
                {
                    NextRunInterval = (int)_pollingInterval.TotalMilliseconds
                };
                await InternalConnect(processorConnectObj);
            }
            catch (Exception ex)
            {
                _logger.LogError($"Error in PollingTick: {ex.Message}", ex);
            }
            finally
            {
                Volatile.Write(ref _isPolling, 0);
            }
        }

        private async Task HandleSystemUrlChangedAsync(SystemUrl newSystemUrl)
        {
            _systemUrl = newSystemUrl;
            await Reconnect();
        }
        public new async Task Shutdown()
        {
            _pollingTimer.Stop();
            _pollingTimer.Dispose();
            await base.Shutdown();
        }

        public void Dispose()
        {
            _pollingTimer.Stop();
            _pollingTimer.Dispose();
            _netConfig.OnSystemUrlChangedAsync -= HandleSystemUrlChangedAsync;
        }
        private static SystemUrl DeriveSystemUrl(NetConnectConfig netConnectConfig)
        {
            return netConnectConfig.LocalSystemUrl;
        }

        protected override void InitRabbitMQObjs()
        {
            _rabbitMQObjs = new List<RabbitMQObj>();

            // A fresh device-auth processor only publishes bootstrap requests. The
            // listener is reconnected after AuthService installs its real AppID and
            // OAuth RabbitMQ connection, so it must not consume shared setup messages.
            if (ProcessorBootstrap.IsBootstrapAppId(_netConfig.AppID))
            {
                _logger.LogInformation(
                    "Processor is in bootstrap setup mode; inbound RabbitMQ consumers will not be created.");
                return;
            }

            string processorRoutingId = ProcessorRabbitTopology.GetRoutingId(_netConfig.AppID);
            var operations = new (string Operation, int MessageTimeout)[]
            {
                ("processorConnect", 60000),
                ("removePingInfos", 60000),
                ("processorInit", 0),
                ("processorAlertFlag", 0),
                ("processorAlertSent", 0),
                ("processorQueueDic", 0),
                ("processorResetAlerts", 0),
                ("processorWakeUp", 60000),
                ("processorAuthKey", 600000),
                ("processorUserEvent", 600000),
                ("processorScan", 6000000),
                ("processorCommand", 6000000),
                ("cancelCommand", 6000000),
                ("addCmdProcessor", 120000),
                ("deleteCmdProcessor", 120000),
                ("getCmdProcessorHelp", 120000),
                ("getCmdProcessorList", 120000),
                ("getCmdProcessorSource", 120000),
                ("addConnect", 120000),
                ("deleteConnect", 120000),
                ("getConnectList", 120000),
                ("getConnectSource", 120000)
            };
            foreach (var (operation, messageTimeout) in operations)
            {
                _rabbitMQObjs.Add(new RabbitMQObj
                {
                    ExchangeName = ProcessorRabbitTopology.CommandsExchange,
                    QueueName = ProcessorRabbitTopology.BuildQueueName(processorRoutingId, operation),
                    UseExplicitQueueName = true,
                    DeclareExchange = false,
                    RoutingKeys = new List<string>
                    {
                        ProcessorRabbitTopology.BuildRoutingKey(processorRoutingId, operation)
                    },
                    Type = ExchangeType.Topic,
                    FuncName = operation,
                    MessageTimeout = messageTimeout
                });
            }
        }
        protected override async Task<ResultObj> DeclareConsumers()
        {
            var result = new ResultObj();
            try
            {
                await Parallel.ForEachAsync(_rabbitMQObjs, async (rabbitMQObj, cancellationToken) =>
                {
                    if (rabbitMQObj.ConnectChannel == null || !rabbitMQObj.ConnectChannel.IsOpen)
                    {
                        throw new InvalidOperationException(
                            $"RabbitMQ channel for {rabbitMQObj.QueueName} is unavailable.");
                    }

                    rabbitMQObj.Consumer = new AsyncEventingBasicConsumer(rabbitMQObj.ConnectChannel);
                    await rabbitMQObj.ConnectChannel.BasicConsumeAsync(
                        queue: rabbitMQObj.QueueName,
                        autoAck: false,
                        consumer: rabbitMQObj.Consumer);

                    switch (rabbitMQObj.FuncName)
                    {
                        case "processorConnect":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorConnect", (model, ea) =>
                            {
                                result = Connect(ConvertToObject<ProcessorConnectObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "removePingInfos":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "removePingInfos", (model, ea) =>
                            {
                                result = RemovePingInfos(ConvertToObject<ProcessorDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "processorInit":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorInit", async (model, ea) =>
                            {
                                result = await Init(ConvertToObject<ProcessorInitObj>(model, ea));
                            });
                            break;
                        case "processorAlertFlag":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorAlertFlag", (model, ea) =>
                            {
                                result = AlertFlag(ConvertToList<List<int>>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "processorAlertSent":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorAlertSent", (model, ea) =>
                            {
                                result = AlertSent(ConvertToList<List<int>>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "processorQueueDic":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorQueueDic", async (model, ea) =>
                            {
                                result = await QueueDic(ConvertToObject<ProcessorQueueDicObj>(model, ea));
                            });
                            break;
                        case "processorResetAlerts":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorResetAlerts", async (model, ea) =>
                            {
                                result = await ResetAlerts(ConvertToList<List<int>>(model, ea));
                            });
                            break;
                        case "processorWakeUp":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorWakeUp", async (_, _) =>
                            {
                                result = await WakeUp();
                            });
                            break;
                        case "processorAuthKey":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorAuthKey", async (model, ea) =>
                            {
                                result = await SetAuthKey(ConvertToObject<ProcessorInitObj>(model, ea));
                            });
                            break;
                        case "processorUserEvent":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorUserEvent", async (model, ea) =>
                            {
                                result = await ProcessorUserEvent(ConvertToObject<ProcessorUserEventObj>(model, ea));
                            });
                            break;
                        case "processorScan":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorScan", (model, ea) =>
                            {
                                _ = ProcessorScan(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "processorCommand":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "processorCommand", (model, ea) =>
                            {
                                _ = ProcessorCommand(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "cancelCommand":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "cancelCommand", (model, ea) =>
                            {
                                _ = CancelCommand(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "getCmdProcessorHelp":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "getCmdProcessorHelp", (model, ea) =>
                            {
                                _ = GetCommandHelp(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "getCmdProcessorSource":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "getCmdProcessorSource", (model, ea) =>
                            {
                                _ = GetCommandSource(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "addCmdProcessor":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "addCmdProcessor", (model, ea) =>
                            {
                                _ = AddCmdProcessor(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "deleteCmdProcessor":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "deleteCmdProcessor", (model, ea) =>
                            {
                                _ = DeleteCmdProcessor(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "getCmdProcessorList":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "getCmdProcessorList", (model, ea) =>
                            {
                                _ = GetCommandList(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "addConnect":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "addConnect", (model, ea) =>
                            {
                                _ = AddConnect(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "deleteConnect":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "deleteConnect", (model, ea) =>
                            {
                                _ = DeleteConnect(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "getConnectList":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "getConnectList", (model, ea) =>
                            {
                                _ = GetConnectList(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                        case "getConnectSource":
                            await RegisterConsumerHandlerAsync(rabbitMQObj, 1, "getConnectSource", (model, ea) =>
                            {
                                _ = GetConnectSource(ConvertToObject<ProcessorScanDataObj>(model, ea));
                                return Task.CompletedTask;
                            });
                            break;
                    }
                });
                _netConfig.ActiveRabbitTopologyVersion = ProcessorRabbitTopology.Version;
                result.Success = true;
                result.Message += " Success : Declared all consumers ";
            }
            catch (Exception e)
            {
                string message = " Error : failed to declate consumers. Error was : " + e.ToString() + " . ";
                result.Message += message;
                Console.WriteLine(result.Message);
                result.Success = false;
            }
            return result;
        }

        internal async Task<bool> ValidateBackendSignatureAsync(string operation, IBackendSignedMessage message, ResultObj result)
        {
            if (MessageSecurityPolicyRegistry.Requires(operation, _netConfig.AppID, MessageProtection.MlDsa) &&
                await _authKeySignatureVerifier.VerifyBackendMessageAsync(operation, message).ConfigureAwait(false))
            {
                if (_replayGuard.IsReplay("backend:" + message.BackendSignature))
                {
                    result.Success = false;
                    result.Message += "Error : Replayed backend message detected. ";
                    _logger.LogWarning(
                        "Replay rejected. Operation: {Operation}; payload type: {PayloadType}.",
                        operation, message.GetType().Name);
                    return false;
                }
                return true;
            }
            result.Success = false;
            result.Message += "Error : Backend ML-DSA signature not valid. ";
            _logger.LogError("{Message} Operation: {Operation}; payload type: {PayloadType}; signature present: {SignaturePresent}.",
                result.Message, operation, message.GetType().Name, !string.IsNullOrWhiteSpace(message.BackendSignature));
            return false;
        }

        private async Task<ResultObj?> AuthorizeSensitiveOperationAsync(
            string operation,
            ProcessorScanDataObj processorScanDataObj,
            ResultObj result)
        {
            var decision = await _sensitiveOperationGate.AuthorizeAsync(new SensitiveOperationRequest
            {
                Operation = operation,
                Type = processorScanDataObj.Type ?? string.Empty,
                Arguments = processorScanDataObj.Arguments ?? string.Empty,
                UseDefaultEndpoint = processorScanDataObj.UseDefaultEndpoint,
                CallingService = processorScanDataObj.CallingService,
                AgentId = processorScanDataObj.AgentID,
                MessageId = processorScanDataObj.MessageID,
                RequestSessionId = processorScanDataObj.LlmServiceObj?.RequestSessionId ?? string.Empty,
                RequestingUserId = processorScanDataObj.LlmServiceObj?.UserInfo?.UserID ?? string.Empty
            }).ConfigureAwait(false);

            if (decision.Allowed)
            {
                return null;
            }

            result.Success = false;
            result.Message += $"Error : {decision.Reason}. ";
            processorScanDataObj.ScanCommandOutput = result.Message;
            processorScanDataObj.ScanCommandSuccess = false;
            _logger.LogWarning("Sensitive operation {Operation}/{Type} denied: {Reason}",
                operation, processorScanDataObj.Type, decision.Reason);
            return result;
        }

        public ResultObj Connect(ProcessorConnectObj? connectObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorConnect : ";
            if (connectObj == null)
            {
                result.Success = false;
                result.Message += "Error : connectObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                if (connectObj.NextRunInterval != 0 && connectObj.NextRunInterval != _pollingInterval.TotalMilliseconds)
                {
                    // Update the interval and restart the timer if necessary
                    _pollingInterval = TimeSpan.FromSeconds(connectObj.NextRunInterval);
                    _pollingTimer.Interval = _pollingInterval.TotalMilliseconds;
                    _pollingTimer.Stop();
                    _pollingTimer.Start();
                    result.Message += $" Success : Reset schedule interval to {connectObj.NextRunInterval}";
                }
                else
                {
                    // Check if the timer is running; if not, start it.
                    if (!_pollingTimer.Enabled)
                    {
                        _pollingTimer.Start();
                        result.Message += " Warning : Timer was not running and has been started.";
                    }
                    else
                    {
                        result.Message += " Success : Timer is already running. No change to schedule interval.";
                    }
                }

                result.Success = true;
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to run Connect : Error was : " + e.ToString() + " ";
            }
            if (result.Success == true)
                _logger.LogDebug(result.Message);
            else _logger.LogError(result.Message);
            return result;
        }

        private async Task<ResultObj> InternalConnect(ProcessorConnectObj? connectObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "RabbitListener : InternalConnect : ";
            if (connectObj == null)
            {
                result.Success = false;
                result.Message += "Error : connectObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                ResultObj connectResult = await _monitorPingProcessor.Connect(connectObj);
                result.Message += connectResult.Message;
                result.Success = connectResult.Success;
                result.Data = connectResult.Data;
                if (result.Success == true)
                    _logger.LogDebug(result.Message);
                else _logger.LogError(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to run Connect : Error was : " + e.ToString() + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public ResultObj RemovePingInfos(ProcessorDataObj? processorDataObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : RemovePingInfos : ";
            if (processorDataObj == null)
            {
                result.Success = false;
                result.Message += "Error : processorDataObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                _monitorPingProcessor.ProcessesMonitorReturnData(processorDataObj);
                result.Message += "Success : updated RemovePingInfos. ";
                result.Success = true;
                _logger.LogDebug(result.Message);
            }
            catch (Exception e)
            {
                result.Success = false;
                result.Message += "Error : Failed to remove PingInfos: Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public async Task<ResultObj> ProcessorCommand(ProcessorScanDataObj? processorScanDataObj)
        {
            string? processorType = "";
            var result = new ResultObj();
            result.Success = false;



            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("processorCommand", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }
            processorType = processorScanDataObj.Type;
            if (string.IsNullOrEmpty(processorType))
            {
                result.Message += $"Error : cmd_processor_type was null or empty.";
                _logger.LogError(result.Message);
                return result;
            }
            var deniedResult = await AuthorizeSensitiveOperationAsync("processorCommand", processorScanDataObj, result);
            if (deniedResult != null)
            {
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return deniedResult;
            }
            var processor = _cmdProcessorProvider.GetProcessor(processorType);
            if (processor == null)
            {
                result.Message += $"Error : {processorType} cmd processor not available for this agent. Try calling the get_cmd_processor_list function to get a list of cmd processors that are available..";
                _logger.LogError(result.Message);
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return result;
            }

            result.Message = $"MessageAPI : Processor{processorType}Command : ";


            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);

                TimeSpan timeout = TimeSpan.FromSeconds(processorScanDataObj.TimeoutSeconds);
                var cts = new CancellationTokenSource(timeout);
                _logger.LogInformation($"{result.Message} Queued {processorType} Command  message_id {processorScanDataObj.MessageID} with arguments {processorScanDataObj.Arguments}");
                var commandResult = await processor.QueueCommand(cts, processorScanDataObj);
                result.Message += $"Success: Ran {processorType} Command message_id {processorScanDataObj.MessageID} . Command Result: {commandResult.Message}";
                result.Success = commandResult.Success;
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Message += $"Error : Failed to run {processorType} Command: Error was : {e.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        public async Task<ResultObj> CancelCommand(ProcessorScanDataObj? processorScanDataObj)
        {
            string? processorType = "";
            var result = new ResultObj();
            result.Success = false;



            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("cancelCommand", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }
            processorType = processorScanDataObj.Type;
            if (string.IsNullOrEmpty(processorType))
            {
                result.Message += $"Error : cmd_processor_type was null or empty.";
                _logger.LogError(result.Message);
                return result;
            }
            var processor = _cmdProcessorProvider.GetProcessor(processorType);
            if (processor == null)
            {
                result.Message += $"Error : {processorType} cmd processor not available for this agent. Try calling the get_cmd_processor_list function to get a list of cmd processors that are available..";
                _logger.LogError(result.Message);
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return result;
            }

            result.Message = $"MessageAPI : Cancel{processorType}Command : ";


            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                var commandResult = await processor.CancelCommand(processorScanDataObj.MessageID);
                result.Message += $" {processorType} CancelCommand Result: {commandResult.Message}";
                result.Success = commandResult.Success;
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Message += $"Error : failed to CancelCommand {processorType} : Error was : {e.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }


        public async Task<ResultObj> DeleteCmdProcessor(ProcessorScanDataObj? processorScanDataObj)
        {
            string? processorType = "";
            var result = new ResultObj();
            result.Success = false;



            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("deleteCmdProcessor", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }
            processorType = processorScanDataObj.Type;
            if (string.IsNullOrEmpty(processorType))
            {
                result.Message += $"Error : cmd_processor_type was null or empty.";
                _logger.LogError(result.Message);
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return result;
            }

            var deniedResult = await AuthorizeSensitiveOperationAsync("deleteCmdProcessor", processorScanDataObj, result);
            if (deniedResult != null)
            {
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return deniedResult;
            }

            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                result = await _cmdProcessorProvider.DeleteCmdProcessor(processorScanDataObj);

                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Message += $"Error : Failed to run get {processorType} help : Error was : {e.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        public async Task<ResultObj> GetCommandHelp(ProcessorScanDataObj? processorScanDataObj)
        {
            string? processorType = "";
            var result = new ResultObj();
            result.Success = false;



            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("getCmdProcessorHelp", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }
            processorType = processorScanDataObj.Type;
            if (string.IsNullOrEmpty(processorType))
            {
                result.Message += $"Error : cmd_processor_type was null or empty.";
                _logger.LogError(result.Message);
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return result;
            }
            var processor = _cmdProcessorProvider.GetProcessor(processorType);
            if (processor == null)
            {
                result.Message += $"Error : {processorType} cmd processor not available for this agent. Try calling the get_cmd_processor_list function to get a list of cmd processors that are available..";
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                _logger.LogError(result.Message);
                return result;
            }

            result.Message = $"MessageAPI : {processorType} GetCommandHelp";


            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                var commandResult = await processor.PublishCommandHelp(processorScanDataObj);
                result.Message += $"Success: Ran get {processorType} help. Result: {commandResult.Message}";
                result.Success = commandResult.Success;
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Message += $"Error : Failed to run get {processorType} help : Error was : {e.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        public async Task<ResultObj> GetCommandSource(ProcessorScanDataObj? processorScanDataObj)
        {
            string? processorType = "";
            var result = new ResultObj();
            result.Success = false;



            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("getCmdProcessorSource", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }
            processorType = processorScanDataObj.Type;
            if (string.IsNullOrEmpty(processorType))
            {
                result.Message += $"Error : cmd_processor_type was null or empty.";
                _logger.LogError(result.Message);
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return result;
            }

            var deniedResult = await AuthorizeSensitiveOperationAsync("getCmdProcessorSource", processorScanDataObj, result);
            if (deniedResult != null)
            {
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return deniedResult;
            }

            var processor = _cmdProcessorProvider.GetProcessor(processorType);
            if (processor == null)
            {
                result.Message += $"Error : {processorType} cmd processor not available for this agent. Try calling the get_cmd_processor_list function to get a list of cmd processors that are available..";
                processorScanDataObj.ScanCommandOutput = result.Message;
                processorScanDataObj.ScanCommandSuccess = false;
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                _logger.LogError(result.Message);
                return result;
            }

            result.Message = $"MessageAPI : {processorType} GetCommandSource";


            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                var resultPublish = await _cmdProcessorProvider.PublishSourceCode(processorScanDataObj);
                result.Success = resultPublish.Success;
                result.Message += resultPublish.Message;
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Message += $"Error : Failed to run get {processorType} help : Error was : {e.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }


        public async Task<ResultObj> GetCommandList(ProcessorScanDataObj? processorScanDataObj)
        {
            string? processorType = "";
            var result = new ResultObj();
            result.Success = false;



            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("getCmdProcessorList", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }



            result.Message = $"MessageAPI : {processorType} GetCommandList";


            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                var processorTypes = _cmdProcessorProvider.ProcessorTypes;
                var processorTypesString = string.Join(", ", processorTypes.Select(type => $"'{type}'"));
                string message = $"Success: got the list of cmd processor types for the agent. cmd_processor_types : [{processorTypesString}]";
                processorScanDataObj.ScanCommandOutput = message;
                var resultPublish = await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                result.Success = resultPublish.Success;
                result.Message += resultPublish.Message;
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Message += $"Error : Failed to run get cmd processor list : Error was : {e.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        public async Task<ResultObj> GetConnectList(ProcessorScanDataObj? processorScanDataObj)
        {
            var result = new ResultObj { Success = false };

            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("getConnectList", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }

            try
            {
                await _connectProvider.PublishAckMessage(processorScanDataObj);
                result = await _connectProvider.PublishConnectList(processorScanDataObj);
                _logger.LogInformation(result.Message);
            }
            catch (Exception ex)
            {
                result.Success = false;
                result.Message = $"Error : Failed to run get connect list : Error was : {ex.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        public async Task<ResultObj> GetConnectSource(ProcessorScanDataObj? processorScanDataObj)
        {
            var result = new ResultObj { Success = false };

            if (processorScanDataObj == null)
            {
                result.Message += "Error : processorScanDataObj was null.";
                _logger.LogError(result.Message);
                return result;
            }

            if (!await ValidateBackendSignatureAsync("getConnectSource", processorScanDataObj, result)) return result;

            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Message += "Error : AuthKey not valid.";
                _logger.LogError(result.Message);
                return result;
            }

            var deniedResult = await AuthorizeSensitiveOperationAsync("getConnectSource", processorScanDataObj, result);
            if (deniedResult != null)
            {
                await _connectProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return deniedResult;
            }

            try
            {
                await _connectProvider.PublishAckMessage(processorScanDataObj);
                result = await _connectProvider.PublishSourceCode(processorScanDataObj);
                _logger.LogInformation(result.Message);
            }
            catch (Exception ex)
            {
                result.Success = false;
                result.Message = $"Error : Failed to run get connect source : Error was : {ex.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        private async Task<ResultObj> AddConnect(ProcessorScanDataObj? processorScanDataObj)
        {
            var result = new ResultObj { Success = false };

            try
            {
                if (processorScanDataObj == null)
                {
                    result.Message += "Error : processorScanDataObj was null.";
                    _logger.LogError(result.Message);
                    return result;
                }

                if (!await ValidateBackendSignatureAsync("addConnect", processorScanDataObj, result)) return result;

                if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
                {
                    result.Message += "Error : AuthKey not valid.";
                    _logger.LogError(result.Message);
                    return result;
                }

                var deniedResult = await AuthorizeSensitiveOperationAsync("addConnect", processorScanDataObj, result);
                if (deniedResult != null)
                {
                    await _connectProvider.PublishScanProcessorDataObj(processorScanDataObj);
                    return deniedResult;
                }

                await _connectProvider.PublishAckMessage(processorScanDataObj);
                result = await _connectProvider.AddConnect(processorScanDataObj);
                _logger.LogInformation(result.Message);
            }
            catch (Exception ex)
            {
                result.Success = false;
                result.Message = $"Error adding connect: {ex.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        private async Task<ResultObj> DeleteConnect(ProcessorScanDataObj? processorScanDataObj)
        {
            var result = new ResultObj { Success = false };

            try
            {
                if (processorScanDataObj == null)
                {
                    result.Message += "Error : processorScanDataObj was null.";
                    _logger.LogError(result.Message);
                    return result;
                }

                if (!await ValidateBackendSignatureAsync("deleteConnect", processorScanDataObj, result)) return result;

                if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
                {
                    result.Message += "Error : AuthKey not valid.";
                    _logger.LogError(result.Message);
                    return result;
                }

                var deniedResult = await AuthorizeSensitiveOperationAsync("deleteConnect", processorScanDataObj, result);
                if (deniedResult != null)
                {
                    await _connectProvider.PublishScanProcessorDataObj(processorScanDataObj);
                    return deniedResult;
                }

                await _connectProvider.PublishAckMessage(processorScanDataObj);
                result = await _connectProvider.DeleteConnect(processorScanDataObj);
                _logger.LogInformation(result.Message);
            }
            catch (Exception ex)
            {
                result.Success = false;
                result.Message = $"Error deleting connect: {ex.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }
        private async Task<ResultObj> AddCmdProcessor(ProcessorScanDataObj? processorScanDataObj)
        {
            var result = new ResultObj { Success = false };

            try
            {
                if (processorScanDataObj == null)
                {
                    result.Success = false;
                    result.Message += "Error : processorScanDataObj was null .";
                    _logger.LogError(result.Message);
                    return result;

                }
                if (!await ValidateBackendSignatureAsync("addCmdProcessor", processorScanDataObj, result)) return result;
                if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
                {
                    result.Success = false;
                    result.Message += "Error : AuthKey not valid .";
                    _logger.LogError(result.Message);
                    return result;

                }

                var deniedResult = await AuthorizeSensitiveOperationAsync("addCmdProcessor", processorScanDataObj, result);
                if (deniedResult != null)
                {
                    await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                    return deniedResult;
                }

                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                result = await _cmdProcessorProvider.AddCmdProcessor(processorScanDataObj);
                _logger.LogInformation(result.Message);
            }
            catch (Exception ex)
            {
                result.Success = false;
                result.Message = $"Error adding CmdProcessor: {ex.Message}";
                _logger.LogError(result.Message);
            }

            return result;
        }

        public async Task<ResultObj> ProcessorScan(ProcessorScanDataObj? processorScanDataObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorScan : ";
            if (processorScanDataObj == null)
            {
                result.Success = false;
                result.Message += "Error : processorScanDataObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            if (!await ValidateBackendSignatureAsync("processorScan", processorScanDataObj, result)) return result;
            if (processorScanDataObj.AuthKey != _netConfig.AuthKey)
            {
                result.Success = false;
                result.Message += "Error : AuthKey not valid .";
                _logger.LogError(result.Message);
                return result;

            }
            var deniedResult = await AuthorizeSensitiveOperationAsync("processorScan", processorScanDataObj, result);
            if (deniedResult != null)
            {
                await _cmdProcessorProvider.PublishScanProcessorDataObj(processorScanDataObj);
                return deniedResult;
            }
            try
            {
                await _cmdProcessorProvider.PublishAckMessage(processorScanDataObj);
                var cmdProcessor = _cmdProcessorProvider.GetProcessor("nmap");
                if (cmdProcessor != null)
                {
                    cmdProcessor.UseDefaultEndpoint = processorScanDataObj.UseDefaultEndpoint;
                    await cmdProcessor.Scan();
                    result.Message += "Success : updated RemovePingInfos. ";
                    result.Success = true;
                }
                else
                {
                    result.Success = false;
                    result.Message += " Error : could not find a nmap cmd processor to perform the scan with.";
                }

            }
            catch (Exception e)
            {
                result.Success = false;
                result.Message += "Error : Failed to remove PingInfos: Error was : " + e.Message + " ";

            }
            if (result.Success) _logger.LogInformation(result.Message);
            else _logger.LogError(result.Message);
            return result;
        }
        public async Task<ResultObj> Init(ProcessorInitObj? initObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = " MessageAPI : Start ProcessorInit : ";
            if (initObj == null)
            {
                result.Success = false;
                result.Message += " Error : initObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            if (!await ValidateBackendSignatureAsync("processorInit", initObj, result)) return result;
            if (initObj.AuthKey != _netConfig.AuthKey)
            {
                result.Success = false;
                result.Message += "Error : AuthKey not valid .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                await _monitorPingProcessor.Init(initObj);
                await _connectProvider.PublishMeasurementCatalogue();
                result.Message += " Finished Processor.Init . ";
                result.Success = true;
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public ResultObj AlertFlag(List<int>? monitorPingInfoIds)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorAlertFlag : ";
            if (monitorPingInfoIds == null)
            {
                result.Success = false;
                result.Message += "Error : monitorPingInfoIds was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                monitorPingInfoIds.ForEach(f => _logger.LogDebug("ProcessorAlertFlag Found MonitorPingInfo ID=" + f));
                List<ResultObj> results = _monitorPingProcessor.UpdateAlertFlag(monitorPingInfoIds, true);
                result.Success = results.Where(w => w.Success == false).ToList().Count() == 0;
                if (result.Success) result.Message += "Success ran ok ";
                else
                {
                    results.Select(s => s.Message).ToList().ForEach(f => result.Message += f);
                    result.Data = results;
                }
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public ResultObj AlertSent(List<int>? monitorIPIDs)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorAlertSent : ";
            if (monitorIPIDs == null)
            {
                result.Success = false;
                result.Message += "Error : monitorIPIDs was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                monitorIPIDs.ForEach(f => _logger.LogDebug("ProcessorSentFlag Found monitorIPID =" + f));
                List<ResultObj> results = _monitorPingProcessor.UpdateAlertSent(monitorIPIDs, true);
                result.Success = results.Where(w => w.Success == false).ToList().Count() == 0;
                if (result.Success) result.Message += "Success ran ok ";
                else
                {
                    results.Select(s => s.Message).ToList().ForEach(f => result.Message += f);
                    result.Data = results;
                }
                _logger.LogInformation(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public async Task<ResultObj> ResetAlerts(List<int>? monitorIPIDs)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorResetAlerts : ";
            if (monitorIPIDs == null)
            {
                result.Success = false;
                result.Message += "Error : monitorIPIDs was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                var results = await _monitorPingProcessor.ResetAlerts(monitorIPIDs);
                results.ForEach(f => result.Message += f.Message);
                result.Success = results.All(a => a.Success == true) && results.Count() != 0;
                result.Data = results;
                if (result.Success == true)
                    _logger.LogInformation(result.Message);
                else _logger.LogError(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public async Task<ResultObj> QueueDic(ProcessorQueueDicObj? queueDicObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorQueueDic : ";
            if (queueDicObj == null)
            {
                result.Success = false;
                result.Message += "Error : queueDicObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            if (!await ValidateBackendSignatureAsync("processorQueueDic", queueDicObj, result)) return result;
            if (queueDicObj.AuthKey != _netConfig.AuthKey)
            {
                result.Success = false;
                result.Message += "Error : AuthKey not valid .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                ResultObj alertResult = await _monitorPingProcessor.ReconcileAlertStates(queueDicObj.MonitorAlertStates);
                result.Message += alertResult.Message;
                ResultObj connectResult = _monitorPingProcessor.AddMonitorIPsToQueueDic(queueDicObj);
                result.Message += connectResult.Message;
                result.Success = alertResult.Success && connectResult.Success;
                result.Data = connectResult.Data;
                if (connectResult.Success && !queueDicObj.ReplaceAllHosts)
                {
                    var processorUserEventObj = new ProcessorUserEventObj();
                    processorUserEventObj.IsHostsAdded = true;
                    await _monitorPingProcessor.ProcessorUserEvent(processorUserEventObj);
                }
                if (result.Success == true)
                    _logger.LogInformation(result.Message);
                else _logger.LogError(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += "Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }

        public async Task<ResultObj> SetAuthKey(ProcessorInitObj? processorInitObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : SetAuthKey : ";
            if (processorInitObj == null)
            {
                result.Success = false;
                result.Message += " Error : processorInitObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            if (processorInitObj.AuthKey == null)
            {
                result.Success = false;
                result.Message += " Error : authKey was null .";
                _logger.LogError(result.Message);
                return result;

            }
            if (!await _authKeySignatureVerifier.VerifyAsync(processorInitObj).ConfigureAwait(false))
            {
                result.Message += " Error : AuthKey signature validation failed.";
                _logger.LogError(result.Message);
                return result;
            }
            if (_replayGuard.IsReplay("authkey:" + processorInitObj.AuthKeySignature))
            {
                result.Success = false;
                result.Message += " Error : Replayed processorAuthKey message detected.";
                _logger.LogWarning("Replay rejected for processorAuthKey.");
                return result;
            }
            try
            {
                ResultObj connectResult = await _monitorPingProcessor.SetAuthKey(processorInitObj);
                result.Message += connectResult.Message;
                result.Success = connectResult.Success;
                result.Data = connectResult.Data;
                if (result.Success == true)
                    _logger.LogInformation(result.Message);
                else _logger.LogError(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += " Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }
        public async Task<ResultObj> ProcessorUserEvent(ProcessorUserEventObj? processorUserEventObj)
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = "MessageAPI : ProcessorUserEvent : ";
            if (processorUserEventObj == null)
            {
                result.Success = false;
                result.Message += " Error : processorUserEventObj was null .";
                _logger.LogError(result.Message);
                return result;

            }
            try
            {
                ResultObj connectResult = await _monitorPingProcessor.ProcessorUserEvent(processorUserEventObj);
                result.Message += connectResult.Message;
                result.Success = connectResult.Success;
                result.Data = connectResult.Data;
                if (result.Success == true)
                    _logger.LogInformation(result.Message);
                else _logger.LogError(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += " Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }


        public async Task<ResultObj> WakeUp()
        {
            ResultObj result = new ResultObj();
            result.Success = false;
            result.Message = " MessageAPI : WakeUp : ";
            try
            {
                ResultObj connectResult = await _monitorPingProcessor.WakeUp();
                result.Message += connectResult.Message;
                result.Success = connectResult.Success;
                result.Data = connectResult.Data;
                if (result.Success == true)
                    _logger.LogDebug(result.Message);
                else _logger.LogError(result.Message);
            }
            catch (Exception e)
            {
                result.Data = null;
                result.Success = false;
                result.Message += " Error : Failed to receive message : Error was : " + e.Message + " ";
                _logger.LogError(result.Message);
            }
            return result;
        }


    }
}
