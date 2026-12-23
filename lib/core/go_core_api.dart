import 'dart:async';

import 'package:fl_clash/common/recipe.dart';
import 'package:fl_clash/enum/enum.dart';

import 'api/core_api.dart';
import 'api/dto.dart';
import 'legacy/legacy_channel.dart';

/// Adapter implementing upstream's [CoreApi] over the legacy Go/mihomo runtime
/// (`core/` + `fansa91/mihomo` `flclash` branch) via [LegacyGoChannel].
///
/// Method grouping:
///   1. Lifecycle & system (1:1 with `core/protocol.go`)
///   2. Config & profiles
///   3. Proxies, validation & share links
///   4. Providers, rules & geo
///   5. Traffic, connections, logs, DNS & routing (polling + event stream)
///   6. MITM base (1:1 with `core/protocol.go`)
///   7. Concord-only features (graceful degradation stubs)
final class GoCoreApi implements CoreApi {
  final LegacyGoChannel channel;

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

  StreamSubscription<Map<String, Object?>>? _eventSub;
  EngineStatus _status = const EngineStatus(state: EngineState.created);
  int _seq = 0;

  GoCoreApi(this.channel) {
    _eventSub = channel.events.listen(_handleLegacyEvent);
  }

  @override
  int? get readySession => null;

  void _handleLegacyEvent(Map<String, Object?> event) {
    final type = event['type']?.toString();
    final data = event['data'];
    switch (type) {
      case 'log':
        if (data is Map) {
          _logs.add([LogEntry.fromJson(Map<String, dynamic>.from(data))]);
        }
      case 'dns':
        if (data is Map) {
          _dns.add((
            entries: [DnsEntry.fromJson(Map<String, dynamic>.from(data))],
            dropped: 0,
          ));
        }
      case 'routeChanged':
      case 'route':
        if (data is Map) {
          _route.add(RouteStampDto.fromJson(Map<String, dynamic>.from(data)));
        }
      case 'delay':
        if (data is Map) {
          final m = Map<String, dynamic>.from(data);
          final name = m['name']?.toString() ?? '';
          final url = m['url']?.toString() ?? '';
          final value = (m['value'] as num?)?.toInt() ?? -2;
          _events.add([
            DelayEvent(DelayResult(name: name, url: url, value: value)),
          ]);
        }
      default:
        break;
    }
  }

  void dispose() {
    _eventSub?.cancel();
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
  // 1. Lifecycle & system
  // ---------------------------------------------------------------------------

  @override
  Future<void> init({required String home, int? sdkInt}) async {
    await channel.call(
      'core.init',
      arguments: {'home-dir': home, 'version': sdkInt ?? 0},
    );
    _status = const EngineStatus(state: EngineState.initialized);
    _engineStatus.add(_status);
  }

  @override
  Future<void> releaseMemory() => channel.call('core.gc');

  @override
  Future<CoreStats> stats({StatsView? view}) async {
    final result = await channel.call('core.memory');
    if (result is Map) {
      final rss = (result['inuse'] as num?)?.toInt() ?? 0;
      return CoreStats(rss: rss);
    }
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
  Future<void> debugCrash() => channel.call('core.crash');

  @override
  Future<EngineStatus> engineStatus() async => _status;

  @override
  Stream<EngineStatus> watchEngineStatus() => _engineStatus.stream;

  @override
  Future<void> startEngine() async {
    await channel.call('listener.start');
    _status = const EngineStatus(state: EngineState.running);
    _engineStatus.add(_status);
  }

  @override
  Future<void> stopEngine() async {
    await channel.call('listener.stop');
    _status = const EngineStatus(state: EngineState.configured);
    _engineStatus.add(_status);
  }

  // ---------------------------------------------------------------------------
  // 2. Config & profiles
  // ---------------------------------------------------------------------------

  static Map<String, Object?> _encodeCoreOptions(CoreOptionsArg options) => {
    'test-url': options.testUrl,
    'skip-cert-verify': options.skipCertVerify,
    'delay-test-timeout': options.delayTestTimeout,
    'mitm-capture': options.mitmCapture,
  };

  @override
  Future<ConfigApplyResult> applyConfig({
    required ApplyProfile profile,
    required Map<String, String> selection,
    required CoreOptionsArg options,
    required HostSettings host,
    required JsonMap tailscaleInbound,
    int? generation,
  }) async {
    final base = switch (profile) {
      ComposeProfile(:final recipe) => {'path': recipe.source, 'overlay': ''},
      FallbackProfile() => null,
    };
    await channel.call(
      'config.setup',
      arguments: {
        'base': ?base,
        'selected-map': selection,
        'options': _encodeCoreOptions(options),
      },
    );
    _status = const EngineStatus(state: EngineState.configured);
    _engineStatus.add(_status);
    return const ConfigApplyResult();
  }

  @override
  Future<int> patchConfig(ConfigPatch patch, {int? generation}) async {
    final arguments = <String, Object?>{
      if (patch.tun case final tun?)
        'tun': {
          'enable': tun.enable,
          'device': ?tun.device,
          'auto-route': ?tun.autoRoute,
        },
      'allow-lan': ?patch.allowLan,
      'mixed-port': ?patch.mixedPort,
      'find-process-mode': ?patch.findProcessMode,
      'mode': ?patch.mode,
      'log-level': ?patch.logLevel?.name,
      'ipv6': ?patch.ipv6,
      'tcp-concurrent': ?patch.tcpConcurrent,
      if (patch.host case final host?) ...{
        'external-controller': host.externalController,
        'secret': host.secret,
      },
      'unified-delay': ?patch.unifiedDelay,
      'authentication': ?patch.authentication,
      'geo-auto-update': ?patch.geoAutoUpdate,
      'geo-update-interval': ?patch.geoUpdateInterval,
      if (patch.geoxUrl != null && patch.geoxUrl!.isNotEmpty)
        'geox-url': patch.geoxUrl,
      if (patch.options case final options?)
        'options': _encodeCoreOptions(options),
    };
    await channel.call('config.update', arguments: arguments);
    return ++_seq;
  }

  @override
  Future<GeneralStateDto> general() async {
    return GeneralStateDto(
      seq: _seq,
      general: const GeneralSettings(
        mode: 'rule',
        logLevel: 'info',
        allowLan: false,
        ipv6: false,
        mixedPort: 7890,
        tcpConcurrent: false,
        findProcessMode: 'strict',
      ),
      selections: const {},
    );
  }

  @override
  Future<TextOutput> decryptConfig(
    String profilePath,
    String key, {
    String? outputFile,
  }) async {
    final res = await channel.call(
      'config.decrypt',
      arguments: {'path': profilePath, 'age-secret-key': key},
    );
    return TextOutput(text: res?.toString());
  }

  @override
  Future<ProfilePreview> previewProfile(
    Recipe recipe, {
    bool document = false,
  }) async {
    final res = await channel.call(
      'config.validate',
      arguments: {'path': recipe.source},
    );
    if (res is String && res.isNotEmpty) {
      throw StateError(res);
    }
    return const ProfilePreview();
  }

  @override
  Future<void> clearEffect(int profileId) =>
      channel.call('profile.clearEffect', arguments: {'profile-id': profileId});

  // ---------------------------------------------------------------------------
  // 3. Proxies, validation & share links
  // ---------------------------------------------------------------------------

  @override
  Stream<ProxyUpdate> watchProxies() => _proxies.stream;

  @override
  Future<SelectResult> selectProxy(String group, String proxy) async {
    await channel.call(
      'proxy.select',
      arguments: {'group-name': group, 'proxy-name': proxy},
    );
    return (changed: true, seq: ++_seq);
  }

  @override
  Future<JsonMap?> proxyDefinition(String name) async {
    final res = await channel.call(
      'proxy.definition',
      arguments: {'name': name},
    );
    return res is Map ? Map<String, dynamic>.from(res) : null;
  }

  @override
  Future<DelayResult> testDelay(
    String proxy, {
    String? url,
    int? timeout,
    Future<void>? abort,
  }) async {
    final testUrl = url ?? 'https://www.gstatic.com/generate_204';
    final res = await channel.call(
      'proxy.testDelay',
      arguments: {
        'proxy-name': proxy,
        'test-url': testUrl,
        'timeout': timeout ?? 5000,
      },
      abort: abort,
    );
    final value = res is Map
        ? (res['value'] as num?)?.toInt() ?? -2
        : (res is num ? res.toInt() : -2);
    return DelayResult(name: proxy, url: testUrl, value: value);
  }

  @override
  Future<Map<int, String>> validateProxies(List<JsonMap> proxies) async {
    final res = await channel.call(
      'proxy.validate',
      arguments: {'proxies': proxies},
    );
    if (res is Map) {
      return res.map((k, v) => MapEntry(int.parse(k.toString()), v.toString()));
    }
    return const {};
  }

  @override
  Future<Map<int, String>> validateFilters(List<String> filters) async {
    final res = await channel.call(
      'filter.validate',
      arguments: {'filters': filters},
    );
    if (res is Map) {
      return res.map((k, v) => MapEntry(int.parse(k.toString()), v.toString()));
    }
    return const {};
  }

  @override
  Future<List<JsonMap>> convertSubscription(String profilePath) async {
    final res = await channel.call(
      'proxy.convert',
      arguments: {'path': profilePath},
    );
    if (res is List) {
      return res
          .whereType<Map>()
          .map((e) => Map<String, dynamic>.from(e))
          .toList();
    }
    return const [];
  }

  @override
  Future<List<String>> encodeLinks(List<JsonMap> proxies) async {
    final res = await channel.call(
      'shareLink.encode',
      arguments: {'proxies': proxies},
    );
    if (res is List) {
      return res.map((e) => e.toString()).toList();
    }
    return const [];
  }

  @override
  Future<List<List<JsonMap>>> decodeLinks(List<String> lines) async {
    final res = await channel.call(
      'shareLink.decode',
      arguments: {'lines': lines},
    );
    if (res is List) {
      return res
          .whereType<List>()
          .map(
            (group) => group
                .whereType<Map>()
                .map((e) => Map<String, dynamic>.from(e))
                .toList(),
          )
          .toList();
    }
    return const [];
  }

  // ---------------------------------------------------------------------------
  // 4. Providers, rules & geo
  // ---------------------------------------------------------------------------

  @override
  Future<List<ProviderInfo>> providers() async {
    final res = await channel.call('provider.list');
    if (res is List) {
      return res
          .whereType<Map>()
          .map((e) => ProviderInfo.fromJson(Map<String, dynamic>.from(e)))
          .toList();
    }
    return const [];
  }

  @override
  Future<ProviderInfo?> provider(String name) async {
    final res = await channel.call('provider.get', arguments: {'name': name});
    return res is Map
        ? ProviderInfo.fromJson(Map<String, dynamic>.from(res))
        : null;
  }

  @override
  Future<void> updateProvider(String name) =>
      channel.call('provider.update', arguments: {'name': name});

  @override
  Future<void> sideLoadProvider(String name, String data) => channel.call(
    'provider.sideLoad',
    arguments: {'name': name, 'data': data},
  );

  @override
  Future<TextOutput> dumpRuleSet(
    String profilePath, {
    String? outputFile,
  }) async {
    final res = await channel.call(
      'ruleSet.dump',
      arguments: {'path': profilePath},
    );
    return TextOutput(text: res?.toString());
  }

  @override
  Future<Object?> ruleList() => channel.call('rule.list');

  @override
  Future<RuleSetInfoDto> inspectRuleSet(String name, {String? url}) async {
    final res = await channel.call(
      'ruleSet.compile',
      arguments: {'name': name, 'url': url ?? ''},
    );
    if (res is Map) {
      return RuleSetInfoDto.fromJson(Map<String, dynamic>.from(res));
    }
    return const RuleSetInfoDto(behavior: '', format: '');
  }

  @override
  Future<void> updateGeo(String kind) =>
      channel.call('geo.update', arguments: {'type': kind});

  // ---------------------------------------------------------------------------
  // 5. Traffic, connections, logs, DNS & routing
  // ---------------------------------------------------------------------------

  @override
  Stream<TrafficSample> watchTraffic({
    int? intervalMs,
    bool onlyProxy = false,
    bool changesOnly = false,
  }) {
    Timer? timer;
    late final StreamController<TrafficSample> controller;
    controller = StreamController<TrafficSample>(
      onListen: () {
        final period = Duration(milliseconds: intervalMs ?? 1000);
        timer = Timer.periodic(period, (_) async {
          try {
            final res = await channel.call(
              'traffic.current',
              arguments: {'only-proxy': onlyProxy},
            );
            if (res is Map && !controller.isClosed) {
              controller.add(
                TrafficSample.fromJson(Map<String, dynamic>.from(res)),
              );
            }
          } catch (_) {
            // Ignore transient polling failures while core restarts.
          }
        });
      },
      onCancel: () async {
        timer?.cancel();
        await controller.close();
      },
    );
    return controller.stream;
  }

  @override
  Future<void> resetTraffic() => channel.call('traffic.reset');

  @override
  Stream<ConnectionUpdate> watchConnections({
    int? maxBatchMs,
    bool counters = true,
  }) => _connections.stream;

  @override
  Future<void> closeConnections({List<int>? ids}) async {
    if (ids == null || ids.isEmpty) {
      await channel.call('connection.closeAll');
      return;
    }
    for (final id in ids) {
      await channel.call('connection.close', arguments: {'id': id.toString()});
    }
  }

  @override
  Future<void> resetNetwork() => channel.call('connection.reset');

  @override
  Future<void> updateNetwork({
    List<String>? dnsServers,
    bool interfaceChanged = false,
  }) => channel.call('network.changed');

  @override
  Future<void> clearDnsCache() => channel.call('dns.clearCache');

  @override
  Stream<List<LogEntry>> watchLogs({LogLevel level = LogLevel.debug}) {
    unawaited(channel.call('log.start').catchError((_) => null));
    return _logs.stream;
  }

  @override
  Stream<({List<DnsEntry> entries, int dropped})> watchDns() => _dns.stream;

  @override
  Stream<RouteStampDto> watchRoute() {
    unawaited(
      channel
          .call('route.watch', arguments: {'watch': true})
          .catchError((_) => null),
    );
    return _route.stream;
  }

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
    final res = await channel.call(
      'probe.outboundIp',
      arguments: {'proxy': proxy, 'urls': urls, 'timeout': timeout},
      timeout: guard,
    );
    if (res is Map) {
      return OutboundIp.fromJson(Map<String, dynamic>.from(res));
    }
    return OutboundIp(
      url: urls.isNotEmpty ? urls.first : '',
      body: '',
      delay: -1,
      chains: const [],
      stamp: const RouteStampDto(epoch: 0, version: 0),
    );
  }

  @override
  Future<List<ServiceItem>> checkServices(
    String proxy,
    List<String> names, {
    required int timeout,
    Duration? guard,
  }) async {
    final res = await channel.call(
      'probe.services',
      arguments: {'proxy': proxy, 'names': names, 'timeout': timeout},
      timeout: guard,
    );
    if (res is List) {
      return res
          .whereType<Map>()
          .map((e) => ServiceItem.fromJson(Map<String, dynamic>.from(e)))
          .toList();
    }
    return const [];
  }

  // ---------------------------------------------------------------------------
  // 6. MITM base
  // ---------------------------------------------------------------------------

  @override
  Future<JsonMap?> mitmCertificate() async {
    final res = await channel.call('mitm.certificate');
    return res is Map ? Map<String, dynamic>.from(res) : null;
  }

  @override
  Future<JsonMap> generateMitmCertificate() async {
    final res = await channel.call('mitm.generateCertificate');
    return res is Map ? Map<String, dynamic>.from(res) : const {};
  }

  @override
  Future<JsonMap> validateMitm(JsonMap config) async {
    final res = await channel.call('mitm.validate', arguments: config);
    return res is Map ? Map<String, dynamic>.from(res) : const {};
  }

  @override
  Future<String> issueMitmCertificate(String host) async {
    final res = await channel.call(
      'mitm.issueCertificate',
      arguments: {'host': host},
    );
    return res?.toString() ?? '';
  }

  @override
  Future<Object?> runMitmScript(String name, {Duration? guard}) =>
      channel.call('mitm.runScript', arguments: {'name': name}, timeout: guard);

  @override
  Future<Object?> mitmExchanges(int connectionId) => channel.call(
    'mitm.exchanges',
    arguments: {'connection-id': connectionId.toString()},
  );

  @override
  Future<MitmQueryAnswer> mitmQuery({
    MitmFilter filter = const MitmFilter(),
    int? before,
    int? limit,
    int? since,
    bool facets = false,
    int? rateFrom,
  }) async {
    final res = await channel.call(
      'mitm.query',
      arguments: {
        'before': before,
        'limit': limit,
        'since': since,
        'facets': facets,
      },
    );
    if (res is Map) {
      return MitmQueryAnswer.fromJson(Map<String, dynamic>.from(res));
    }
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
  Future<Object?> mitmExchange(int id) =>
      channel.call('mitm.exchange', arguments: {'id': id});

  @override
  Future<Object?> mitmBody(int id, {required bool response}) =>
      channel.call('mitm.body', arguments: {'id': id, 'response': response});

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
      throw UnsupportedError(
        'Tailscale management is not supported on Go/mihomo backend',
      );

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
    throw UnsupportedError(
      'MITM module loader is not supported on Go/mihomo backend',
    );
  }

  @override
  Future<JsonMap> mitmModuleStatus() async => const {};

  @override
  Future<void> fetchMitmModule({String? name}) async {}
}
