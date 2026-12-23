import 'dart:async';

import 'package:fl_clash/common/constant.dart';
import 'package:fl_clash/common/recipe.dart';
import 'package:fl_clash/enum/enum.dart';

import 'api/core_api.dart';
import 'api/dto.dart';

/// Experimental adapter skeleton that lets the upstream Prism UI talk to the
/// legacy Go/mihomo runtime (`core/` + `fansa91/mihomo` `flclash` branch)
/// through the new [CoreApi] contract instead of Concord.
///
/// Method grouping:
///   1. Direct 1:1 mappings to legacy `CoreHandlerInterface` (`main:lib/core/interface.dart`)
///   2. Stream wrappers (`watch*`) bridging legacy polling/events to `Stream`
///   3. Graceful degradation stubs for Concord-only features (`tailnet*`, `usage`, `mitmModule*`)
///
/// Next step to make this live: restore the legacy Go IPC/FFI client under
/// `lib/core/legacy/` and replace the `UnimplementedError` placeholders below
/// with calls into `CoreHandlerInterface` + DTO conversions.
final class GoCoreApi implements CoreApi {
  final StreamController<EngineStatus> _engineStatus =
      StreamController<EngineStatus>.broadcast();
  final StreamController<ProxyUpdate> _proxies =
      StreamController<ProxyUpdate>.broadcast();
  final StreamController<TrafficSample> _traffic =
      StreamController<TrafficSample>.broadcast();
  final StreamController<ConnectionUpdate> _connections =
      StreamController<ConnectionUpdate>.broadcast();
  final StreamController<List<LogEntry>> _logs =
      StreamController<List<LogEntry>>.broadcast();
  final StreamController<({List<DnsEntry> entries, int dropped})> _dns =
      StreamController<({List<DnsEntry> entries, int dropped})>.broadcast();
  final StreamController<RouteStampDto> _route =
      StreamController<RouteStampDto>.broadcast();
  final StreamController<List<CoreEventDto>> _events =
      StreamController<List<CoreEventDto>>.broadcast();

  EngineStatus _status = const EngineStatus(state: EngineState.created);

  @override
  int? get readySession => null;

  void dispose() {
    _engineStatus.close();
    _proxies.close();
    _traffic.close();
    _connections.close();
    _logs.close();
    _dns.close();
    _route.close();
    _events.close();
  }

  // ---------------------------------------------------------------------------
  // 1. Lifecycle & system (1:1 with legacy CoreHandlerInterface)
  // ---------------------------------------------------------------------------

  @override
  Future<void> init({required String home, int? sdkInt}) async {
    // TODO: delegate to legacy.init(InitParams(homeDir: home, version: sdkInt ?? 0))
    _status = const EngineStatus(state: EngineState.initialized);
    _engineStatus.add(_status);
  }

  @override
  Future<void> releaseMemory() async {
    // TODO: delegate to legacy.forceGc()
  }

  @override
  Future<CoreStats> stats({StatsView? view}) async {
    // TODO: map legacy.getMemoryStats() -> CoreStats(rss: ...)
    return const CoreStats(rss: 0);
  }

  @override
  Future<CapabilitiesInfo> capabilities() async {
    return const CapabilitiesInfo(
      implementation: 'mihomo-go',
      version: 'v1.19.35',
      proxyTypes: [],
      transports: [],
      ruleTypes: [],
      ssPlugins: [],
      congestionControllers: [],
      features: Features(mitm: true, ech: true),
    );
  }

  @override
  Future<List<WarningInfo>> lastWarnings() async => const [];

  @override
  Future<void> debugCrash() async {
    // TODO: delegate to legacy.crash()
  }

  @override
  Future<EngineStatus> engineStatus() async => _status;

  @override
  Stream<EngineStatus> watchEngineStatus() => _engineStatus.stream;

  @override
  Future<void> startEngine() async {
    // TODO: delegate to legacy.startListener()
    _status = const EngineStatus(state: EngineState.running);
    _engineStatus.add(_status);
  }

  @override
  Future<void> stopEngine() async {
    // TODO: delegate to legacy.stopListener()
    _status = const EngineStatus(state: EngineState.configured);
    _engineStatus.add(_status);
  }

  // ---------------------------------------------------------------------------
  // 2. Config & profiles (1:1 with legacy CoreHandlerInterface)
  // ---------------------------------------------------------------------------

  @override
  Future<ConfigApplyResult> applyConfig({
    required ApplyProfile profile,
    required Map<String, String> selection,
    required CoreOptionsArg options,
    required HostSettings host,
    required JsonMap tailscaleInbound,
    int? generation,
  }) async {
    // TODO: map profile/selection/options/host -> legacy.setupConfig(SetupParams(...))
    throw UnimplementedError('Connect GoCoreApi.applyConfig to legacy.setupConfig');
  }

  @override
  Future<int> patchConfig(ConfigPatch patch, {int? generation}) async {
    // TODO: map ConfigPatch -> legacy.updateConfig(UpdateParams(...))
    throw UnimplementedError('Connect GoCoreApi.patchConfig to legacy.updateConfig');
  }

  @override
  Future<GeneralStateDto> general() async {
    throw UnimplementedError('Map current FlClash state -> GeneralStateDto');
  }

  @override
  Future<TextOutput> decryptConfig(
    String profilePath,
    String key, {
    String? outputFile,
  }) async {
    // TODO: delegate to legacy.decryptConfig(profilePath, key)
    throw UnimplementedError('Connect GoCoreApi.decryptConfig to legacy.decryptConfig');
  }

  @override
  Future<ProfilePreview> previewProfile(
    Recipe recipe, {
    bool document = false,
  }) async {
    // TODO: delegate to legacy.validateConfig / legacy.buildProfile
    throw UnimplementedError('Connect GoCoreApi.previewProfile to legacy.buildProfile');
  }

  @override
  Future<void> clearEffect(int profileId) async {
    // TODO: delegate to legacy.clearEffect(profileId)
  }

  // ---------------------------------------------------------------------------
  // 3. Proxies, validation & share links (1:1 with legacy CoreHandlerInterface)
  // ---------------------------------------------------------------------------

  @override
  Stream<ProxyUpdate> watchProxies() => _proxies.stream;

  @override
  Future<SelectResult> selectProxy(String group, String proxy) async {
    // TODO: delegate to legacy.changeProxy(ChangeProxyParams(groupName: group, proxyName: proxy))
    throw UnimplementedError('Connect GoCoreApi.selectProxy to legacy.changeProxy');
  }

  @override
  Future<JsonMap?> proxyDefinition(String name) async {
    // TODO: delegate to legacy.getProxyDefinition(name)
    return null;
  }

  @override
  Future<DelayResult> testDelay(
    String proxy, {
    String? url,
    int? timeout,
    Future<void>? abort,
  }) async {
    // TODO: delegate to legacy.testDelay(TestDelayParams(...))
    throw UnimplementedError('Connect GoCoreApi.testDelay to legacy.testDelay');
  }

  @override
  Future<Map<int, String>> validateProxies(List<JsonMap> proxies) async {
    // TODO: delegate to legacy.validateProxies(proxies)
    return const {};
  }

  @override
  Future<Map<int, String>> validateFilters(List<String> filters) async {
    // TODO: delegate to legacy.validateFilters(filters)
    return const {};
  }

  @override
  Future<List<JsonMap>> convertSubscription(String profilePath) async {
    // TODO: delegate to legacy.convertProxies(profilePath)
    return const [];
  }

  @override
  Future<List<String>> encodeLinks(List<JsonMap> proxies) async {
    // TODO: delegate to legacy.encodeShareLinks(proxies)
    return const [];
  }

  @override
  Future<List<List<JsonMap>>> decodeLinks(List<String> lines) async {
    // TODO: delegate to legacy.decodeShareLinks(lines)
    return const [];
  }

  // ---------------------------------------------------------------------------
  // 4. Providers, rules & geo (1:1 with legacy CoreHandlerInterface)
  // ---------------------------------------------------------------------------

  @override
  Future<List<ProviderInfo>> providers() async {
    // TODO: map legacy.getExternalProviders()
    return const [];
  }

  @override
  Future<ProviderInfo?> provider(String name) async {
    // TODO: map legacy.getExternalProvider(name)
    return null;
  }

  @override
  Future<void> updateProvider(String name) async {
    // TODO: delegate to legacy.updateExternalProvider(name)
  }

  @override
  Future<void> sideLoadProvider(String name, String data) async {
    // TODO: delegate to legacy.sideLoadExternalProvider(...)
  }

  @override
  Future<TextOutput> dumpRuleSet(
    String profilePath, {
    String? outputFile,
  }) async {
    // TODO: delegate to legacy.dumpRuleSet(profilePath)
    throw UnimplementedError('Connect GoCoreApi.dumpRuleSet to legacy.dumpRuleSet');
  }

  @override
  Future<Object?> ruleList() async {
    // TODO: delegate to legacy.getRules()
    return null;
  }

  @override
  Future<RuleSetInfoDto> inspectRuleSet(String name, {String? url}) async {
    // TODO: map legacy.compileRuleSet(name, url: url ?? '')
    throw UnimplementedError('Connect GoCoreApi.inspectRuleSet to legacy.compileRuleSet');
  }

  @override
  Future<void> updateGeo(String kind) async {
    // TODO: delegate to legacy.updateGeoData(kind)
  }

  // ---------------------------------------------------------------------------
  // 5. Traffic, connections, logs, DNS & routing
  // ---------------------------------------------------------------------------

  @override
  Stream<TrafficSample> watchTraffic({
    int? intervalMs,
    bool onlyProxy = false,
    bool changesOnly = false,
  }) => _traffic.stream;

  @override
  Future<void> resetTraffic() async {
    // TODO: delegate to legacy.resetTraffic()
  }

  @override
  Stream<ConnectionUpdate> watchConnections({
    int? maxBatchMs,
    bool counters = true,
  }) => _connections.stream;

  @override
  Future<void> closeConnections({List<int>? ids}) async {
    // TODO: delegate to legacy.closeConnection(id) or legacy.closeConnections()
  }

  @override
  Future<void> resetNetwork() async {
    // TODO: delegate to legacy.resetConnections()
  }

  @override
  Future<void> updateNetwork({
    List<String>? dnsServers,
    bool interfaceChanged = false,
  }) async {
    // TODO: delegate to legacy.reportNetworkChange()
  }

  @override
  Future<void> clearDnsCache() async {
    // TODO: delegate to legacy.clearDnsCache()
  }

  @override
  Stream<List<LogEntry>> watchLogs({LogLevel level = LogLevel.debug}) =>
      _logs.stream;

  @override
  Stream<({List<DnsEntry> entries, int dropped})> watchDns() => _dns.stream;

  @override
  Stream<RouteStampDto> watchRoute() => _route.stream;

  @override
  Stream<List<CoreEventDto>> watchEvents({
    bool delays = false,
    bool state = false,
  }) => _events.stream;

  @override
  Future<OutboundIp> outboundIp(
    String proxy,
    List<String> urls, {
    String? reuse,
    required int timeout,
    Duration? guard,
  }) async {
    // TODO: map legacy.outboundIp(...)
    throw UnimplementedError('Connect GoCoreApi.outboundIp to legacy.outboundIp');
  }

  @override
  Future<List<ServiceItem>> checkServices(
    String proxy,
    List<String> names, {
    required int timeout,
    Duration? guard,
  }) async {
    // TODO: map legacy.serviceCheck(...)
    return const [];
  }

  // ---------------------------------------------------------------------------
  // 6. MITM base (available in legacy CoreHandlerInterface)
  // ---------------------------------------------------------------------------

  @override
  Future<JsonMap?> mitmCertificate() async => null;

  @override
  Future<JsonMap> generateMitmCertificate() async {
    throw UnimplementedError('Connect GoCoreApi.generateMitmCertificate');
  }

  @override
  Future<JsonMap> validateMitm(JsonMap config) async => const {};

  @override
  Future<String> issueMitmCertificate(String host) async {
    throw UnimplementedError('Connect GoCoreApi.issueMitmCertificate');
  }

  @override
  Future<Object?> runMitmScript(String name, {Duration? guard}) async => null;

  @override
  Future<Object?> mitmExchanges(int connectionId) async => null;

  @override
  Future<MitmQueryAnswer> mitmQuery({
    MitmFilter filter = const MitmFilter(),
    int? before,
    int? limit,
    int? since,
    bool facets = false,
    int? rateFrom,
  }) async {
    return const MitmQueryAnswer(
      capturing: false,
      version: 0,
      oldest: 0,
      held: 0,
      matched: 0,
      exchanges: [],
    );
  }

  @override
  Future<Object?> mitmExchange(int id) async => null;

  @override
  Future<Object?> mitmBody(int id, {required bool response}) async => null;

  // ---------------------------------------------------------------------------
  // 7. Concord-only features (graceful degradation stubs)
  // ---------------------------------------------------------------------------

  @override
  Future<MeshStatus> tailnetStatus() async =>
      const MeshStatus(state: MeshState.stopped);

  @override
  Stream<MeshStatus> watchTailnet() => const Stream.empty();

  @override
  Future<void> logoutTailnet() async {}

  @override
  Future<void> loginTailnet() async {}

  @override
  Future<MeshPingResult> pingPeer(String addr, {required Duration timeout}) =>
      throw UnsupportedError('Tailscale management is not supported on Go/mihomo backend');

  @override
  Future<UsageBatch> takeUsage() async => const UsageBatch();

  @override
  Future<void> ackUsage(int id) async {}

  @override
  Future<void> stopUsage() async {}

  @override
  Future<T> readMitmModule<T>(
    String text, {
    Map<String, String> arguments = const {},
    Map<String, String> attachments = const {},
    String language = '',
    required T Function(JsonMap answer) read,
  }) async {
    throw UnsupportedError('MITM module loader is not supported on Go/mihomo backend');
  }

  @override
  Future<JsonMap> mitmModuleStatus() async => const {};

  @override
  Future<void> fetchMitmModule({String? name}) async {}
}
