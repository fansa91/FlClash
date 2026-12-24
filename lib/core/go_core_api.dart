import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:fl_clash/common/recipe.dart';
import 'package:fl_clash/enum/enum.dart';

import 'api/core_api.dart';
import 'api/dto.dart';
import 'api/errors.dart';
import 'legacy/legacy_channel.dart';

final class _GoProxiesReset extends ProxiesReset {
  @override
  final ProxyGroupsDto groups;

  const _GoProxiesReset(this.groups);
}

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
  final StreamController<List<LogEntry>> _logs =
      StreamController<List<LogEntry>>.broadcast();
  final StreamController<({List<DnsEntry> entries, int dropped})> _dns =
      StreamController<({List<DnsEntry> entries, int dropped})>.broadcast();
  final StreamController<RouteStampDto> _route =
      StreamController<RouteStampDto>.broadcast();
  final StreamController<List<CoreEventDto>> _events =
      StreamController<List<CoreEventDto>>.broadcast();

  StreamSubscription<Map<String, Object?>>? _eventSub;
  Timer? _loadedProxiesTimer;
  EngineStatus _status = const EngineStatus(state: EngineState.created);
  int _seq = 0;
  int _nextConnectionId = 1;
  final Map<String, int> _connectionIds = {};
  final Map<int, String> _connectionKeys = {};
  GeneralSettings _general = const GeneralSettings(
    mode: 'rule',
    logLevel: 'info',
    allowLan: false,
    ipv6: false,
    mixedPort: 7890,
    tcpConcurrent: false,
    findProcessMode: 'strict',
  );
  final Map<String, String> _selections = {};

  GoCoreApi(this.channel) {
    _eventSub = channel.events.listen(_handleLegacyEvent);
  }

  @override
  int? get readySession => null;

  RouteStampDto _mapRouteStamp(Map<String, dynamic> map) => RouteStampDto(
    epoch: ((map['core-epoch'] ?? map['epoch']) as num?)?.toInt() ?? 0,
    version: ((map['route-version'] ?? map['version']) as num?)?.toInt() ?? 0,
    running: map['running'] == true,
  );

  void _handleLegacyEvent(Map<String, Object?> event) {
    final type = event['type']?.toString();
    final data = event['data'];
    switch (type) {
      case 'log':
        if (data is Map) {
          final m = Map<String, dynamic>.from(data);
          _logs.add([
            LogEntry(
              level: m['level']?.toString() ?? m['type']?.toString() ?? 'info',
              time:
                  (m['time'] as num?)?.toInt() ??
                  DateTime.now().millisecondsSinceEpoch,
              text: m['text']?.toString() ?? m['payload']?.toString() ?? '',
            ),
          ]);
        }
      case 'dns':
        if (data is Map) {
          final m = Map<String, dynamic>.from(data);
          final rawTime = m['time'];
          final timeMs = switch (rawTime) {
            num value => value.toInt(),
            String value =>
              DateTime.tryParse(value)?.millisecondsSinceEpoch ??
                  DateTime.now().millisecondsSinceEpoch,
            _ => DateTime.now().millisecondsSinceEpoch,
          };
          _dns.add((
            entries: [
              DnsEntry(
                id: (m['id'] as num?)?.toInt(),
                domain: m['domain']?.toString() ?? '',
                type: m['type']?.toString() ?? '',
                initiator: m['initiator']?.toString() ?? '',
                upstream: m['upstream']?.toString() ?? '',
                cached: m['cached'] == true,
                answers:
                    (m['answers'] as List?)
                        ?.map((e) => e.toString())
                        .toList() ??
                    const [],
                rcode: m['rcode']?.toString() ?? '',
                error: m['error']?.toString() ?? '',
                delay: (m['delay'] as num?)?.toInt() ?? 0,
                time: timeMs,
              ),
            ],
            dropped: 0,
          ));
        }
      case 'loaded':
        // Providers load asynchronously after config.setup; refresh group
        // membership once a batch of provider loads settles.
        _loadedProxiesTimer?.cancel();
        _loadedProxiesTimer = Timer(const Duration(milliseconds: 200), () {
          unawaited(_refreshProxies());
        });
      case 'routeChanged':
      case 'route':
        if (data is Map) {
          _route.add(_mapRouteStamp(Map<String, dynamic>.from(data)));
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
    _loadedProxiesTimer?.cancel();
    _eventSub?.cancel();
    _engineStatus.close();
    _proxies.close();
    _traffic.close();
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
      final rss = ((result['rss'] ?? result['inuse']) as num?)?.toInt() ?? 0;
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
      features: Features(mitm: false, ech: true),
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

  static Map<String, dynamic> _deepCopyMap(Map<Object?, Object?> source) => {
    for (final entry in source.entries)
      entry.key.toString(): _deepCopyValue(entry.value),
  };

  static Object? _deepCopyValue(Object? value) {
    if (value is Map) return _deepCopyMap(value);
    if (value is List) return value.map(_deepCopyValue).toList();
    return value;
  }

  static void _deepMerge(
    Map<String, dynamic> target,
    Map<String, Object?> patch,
  ) {
    for (final entry in patch.entries) {
      final existing = target[entry.key];
      final value = entry.value;
      if (existing is Map && value is Map) {
        final merged = _deepCopyMap(existing);
        _deepMerge(merged, Map<String, Object?>.from(value));
        target[entry.key] = merged;
      } else {
        target[entry.key] = _deepCopyValue(value);
      }
    }
  }

  static Object? _readPath(Map<String, dynamic> root, List<String> path) {
    Object? current = root;
    for (final segment in path) {
      if (current is Map && current.containsKey(segment)) {
        current = current[segment];
      } else {
        return null;
      }
    }
    return current;
  }

  static Map<String, dynamic>? _ensureParent(
    Map<String, dynamic> root,
    List<String> path, {
    bool create = false,
  }) {
    if (path.isEmpty) return null;
    Map<String, dynamic> current = root;
    for (var i = 0; i < path.length - 1; i++) {
      final segment = path[i];
      final next = current[segment];
      if (next is Map<String, dynamic>) {
        current = next;
      } else if (next is Map) {
        final copy = _deepCopyMap(next);
        current[segment] = copy;
        current = copy;
      } else if (create) {
        final created = <String, dynamic>{};
        current[segment] = created;
        current = created;
      } else {
        return null;
      }
    }
    return current;
  }

  static bool _matchesCondition(
    Map<String, dynamic> root,
    PatchCondition? condition,
  ) {
    if (condition == null) return true;
    final current = _readPath(root, condition.path);
    final isEqual = current == condition.value;
    return condition.equal ? isEqual : !isEqual;
  }

  static void _applyPatchEntry(Map<String, dynamic> root, PatchEntry entry) {
    if (entry.path.isEmpty || !_matchesCondition(root, entry.condition)) return;
    final key = entry.path.last;
    switch (entry.op) {
      case PatchOp.replace:
        final parent = _ensureParent(root, entry.path, create: true);
        if (parent != null) {
          parent[key] = _deepCopyValue(entry.value);
        }
      case PatchOp.merge:
        if (entry.value is! Map) return;
        final parent = _ensureParent(root, entry.path, create: true);
        if (parent == null) return;
        final existing = parent[key];
        final target = existing is Map
            ? _deepCopyMap(existing)
            : <String, dynamic>{};
        _deepMerge(target, Map<String, Object?>.from(entry.value as Map));
        parent[key] = target;
      case PatchOp.delete:
        final parent = _ensureParent(root, entry.path);
        parent?.remove(key);
      case PatchOp.fill:
        final parent = _ensureParent(root, entry.path, create: true);
        if (parent != null && parent[key] == null) {
          parent[key] = <Object?>[];
        }
      case PatchOp.prepend:
      case PatchOp.append:
        if (entry.value is! List) return;
        final parent = _ensureParent(root, entry.path, create: true);
        if (parent == null) return;
        final existing = parent[key] is List
            ? (parent[key] as List).map(_deepCopyValue).toList()
            : <Object?>[];
        final items = (entry.value as List).map(_deepCopyValue).toList();
        parent[key] = entry.op == PatchOp.prepend
            ? [...items, ...existing]
            : [...existing, ...items];
    }
  }

  Future<String> _buildOverlay(Recipe recipe) async {
    if (recipe.patch.isEmpty) return '';
    try {
      final res = await channel.call(
        'profile.base',
        arguments: {'path': recipe.source},
      );
      if (res is! Map) return '';
      final rawConfig = res['config'];
      final overlay = rawConfig is Map
          ? _deepCopyMap(rawConfig)
          : <String, dynamic>{};
      overlay.remove('rule');
      for (final entry in recipe.patch) {
        _applyPatchEntry(overlay, entry);
      }
      return jsonEncode(overlay);
    } catch (_) {
      return '';
    }
  }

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
      ComposeProfile(:final recipe) => {
        'path': recipe.source,
        'overlay': await _buildOverlay(recipe),
      },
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
    _selections
      ..clear()
      ..addAll(selection);
    _status = const EngineStatus(state: EngineState.configured);
    _engineStatus.add(_status);
    unawaited(_refreshProxies());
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
        'external-controller-cors': {
          'allow-origins': host.externalControllerCors.allowOrigins,
          'allow-private-network': host.externalControllerCors.allowPrivateNetwork,
        },
        'host-credential': host.hostCredential,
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
    _general = GeneralSettings(
      mode: patch.mode ?? _general.mode,
      logLevel: patch.logLevel?.name ?? _general.logLevel,
      allowLan: patch.allowLan ?? _general.allowLan,
      ipv6: patch.ipv6 ?? _general.ipv6,
      mixedPort: patch.mixedPort ?? _general.mixedPort,
      tcpConcurrent: patch.tcpConcurrent ?? _general.tcpConcurrent,
      findProcessMode: patch.findProcessMode ?? _general.findProcessMode,
    );
    return ++_seq;
  }

  @override
  Future<GeneralStateDto> general() async {
    return GeneralStateDto(
      seq: _seq,
      general: _general,
      selections: Map.unmodifiable(_selections),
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
      throw CoreMethodException(
        code: 'rejected',
        message: res,
        details: const {'kind': 'rejected'},
      );
    }
    final baseRes = await channel.call(
      'profile.base',
      arguments: {'path': recipe.source},
    );
    final outboundsRes = await channel.call(
      'profile.outbounds',
      arguments: {'path': recipe.source},
    );
    final base = baseRes is Map
        ? Map<String, dynamic>.from(baseRes)
        : const <String, dynamic>{};
    final outbounds = outboundsRes is Map
        ? Map<String, dynamic>.from(outboundsRes)
        : const <String, dynamic>{};

    final overlay = base['config'] is Map
        ? _deepCopyMap(base['config'] as Map<Object?, Object?>)
        : <String, dynamic>{};
    for (final entry in recipe.patch) {
      _applyPatchEntry(overlay, entry);
    }

    // Mirrors Go's appendRules: patched overlay rules are prepended to the
    // source profile's rules.
    final overlayRules = overlay['rules'];
    final rules =
        (overlayRules is List ? overlayRules.length : 0) +
        ((base['rules'] as num?)?.toInt() ?? 0);

    List<OutboundRef> outboundRefs(String key) => [
      for (final item in (outbounds[key] as List?) ?? const <Object?>[])
        if (item is Map)
          OutboundRef(
            name: item['name']?.toString() ?? '',
            type: item['type']?.toString() ?? '',
          ),
    ];

    String? documentText;
    if (document) {
      final built = await channel.call(
        'profile.build',
        arguments: {'path': recipe.source, 'overlay': jsonEncode(overlay)},
      );
      if (built is String && built.isNotEmpty) {
        final file = File(built);
        try {
          documentText = await file.readAsString();
        } finally {
          try {
            await file.delete();
          } catch (_) {}
        }
      }
    }

    return ProfilePreview(
      proxies: outboundRefs('proxies'),
      proxyGroups: outboundRefs('proxy-groups'),
      rules: rules,
      matchRules:
          (base['match-rules'] as List?)?.map((e) => e.toString()).toList() ??
          const [],
      digest: base['digest']?.toString(),
      document: documentText,
    );
  }

  @override
  Future<void> clearEffect(int profileId) =>
      channel.call('profile.clearEffect', arguments: {'profile-id': profileId});

  // ---------------------------------------------------------------------------
  // 3. Proxies, validation & share links
  // ---------------------------------------------------------------------------

  Future<void> _refreshProxies() async {
    try {
      final res = await channel.call('proxy.list');
      if (res is! Map || _proxies.isClosed) return;
      final order = (res['all'] is List)
          ? (res['all'] as List).map((e) => e.toString()).toList()
          : <String>[];
      final rawProxies = res['proxies'];
      final groups = <GroupInfo>[];
      final nodes = <NodeInfo>[];
      if (rawProxies is Map) {
        for (final entry in rawProxies.entries) {
          final value = entry.value;
          if (value is! Map) continue;
          final map = Map<String, dynamic>.from(value);
          final name = map['name']?.toString() ?? entry.key.toString();
          final type = map['type']?.toString() ?? '';
          if (map['all'] is List) {
            groups.add(
              GroupInfo(
                name: name,
                type: type,
                now: map['now']?.toString(),
                all: (map['all'] as List).map((e) => e.toString()).toList(),
                testUrl: map['testUrl']?.toString() ?? '',
                expectedStatus: map['expectedStatus']?.toString(),
                fixed: map['fixed']?.toString(),
                hidden: map['hidden'] == true,
                icon: map['icon']?.toString() ?? '',
                emptyFallback: map['emptyFallback']?.toString() ?? '',
              ),
            );
          } else {
            nodes.add(
              NodeInfo(
                name: name,
                type: type,
                provider: (map['provider-name'] ?? map['providerName'])
                    ?.toString(),
              ),
            );
          }
        }
      }
      if (!_proxies.isClosed) {
        _proxies.add(
          _GoProxiesReset(
            ProxyGroupsDto(order: order, groups: groups, nodes: nodes),
          ),
        );
      }
    } catch (_) {
      // Ignore transient failures while the core starts or reloads config.
    }
  }

  @override
  Stream<ProxyUpdate> watchProxies() {
    unawaited(_refreshProxies());
    return _proxies.stream;
  }

  @override
  Future<SelectResult> selectProxy(String group, String proxy) async {
    await channel.call(
      'proxy.select',
      arguments: {'group-name': group, 'proxy-name': proxy},
    );
    _selections[group] = proxy;
    unawaited(_refreshProxies());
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

  static Map<int, String> _parseValidationIssues(Object? res) {
    if (res is List) {
      final result = <int, String>{};
      for (final item in res.whereType<Map>()) {
        final index = (item['index'] as num?)?.toInt();
        final message = item['message']?.toString();
        if (index != null && message != null) {
          result[index] = message;
        }
      }
      return result;
    }
    if (res is Map) {
      return res.map((k, v) => MapEntry(int.parse(k.toString()), v.toString()));
    }
    return const {};
  }

  @override
  Future<Map<int, String>> validateProxies(List<JsonMap> proxies) async {
    final res = await channel.call(
      'proxy.validate',
      arguments: {'proxies': proxies},
    );
    return _parseValidationIssues(res);
  }

  @override
  Future<Map<int, String>> validateFilters(List<String> filters) async {
    final res = await channel.call(
      'filter.validate',
      arguments: {'filters': filters},
    );
    return _parseValidationIssues(res);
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

  ProviderInfo _mapProvider(Map<String, dynamic> raw) {
    final updateAtRaw = raw['update-at'] ?? raw['updatedAt'];
    int? updatedAt;
    if (updateAtRaw is num) {
      updatedAt = updateAtRaw.toInt();
    } else if (updateAtRaw is String && updateAtRaw.isNotEmpty) {
      updatedAt = DateTime.tryParse(updateAtRaw)?.millisecondsSinceEpoch;
    }
    final subRaw = raw['subscription-info'] ?? raw['subscriptionInfo'];
    SubscriptionInfoDto? sub;
    if (subRaw is Map) {
      final s = Map<String, dynamic>.from(subRaw);
      sub = SubscriptionInfoDto(
        upload: (s['upload'] as num?)?.toInt() ?? 0,
        download: (s['download'] as num?)?.toInt() ?? 0,
        total: (s['total'] as num?)?.toInt() ?? 0,
        expire: (s['expire'] as num?)?.toInt() ?? 0,
      );
    }
    final rawType = raw['type']?.toString().toLowerCase() ?? '';
    return ProviderInfo(
      name: raw['name']?.toString() ?? '',
      type: rawType.contains('rule')
          ? ProviderKindDto.rule
          : ProviderKindDto.proxy,
      vehicleType:
          (raw['vehicle-type'] ?? raw['vehicleType'])?.toString() ?? '',
      count: (raw['count'] as num?)?.toInt() ?? 0,
      path: raw['path']?.toString() ?? '',
      updatedAt: updatedAt,
      subscriptionInfo: sub,
    );
  }

  @override
  Future<List<ProviderInfo>> providers() async {
    final res = await channel.call('provider.list');
    if (res is List) {
      return res
          .whereType<Map>()
          .map((e) => _mapProvider(Map<String, dynamic>.from(e)))
          .toList();
    }
    return const [];
  }

  @override
  Future<ProviderInfo?> provider(String name) async {
    final res = await channel.call('provider.get', arguments: {'name': name});
    return res is Map ? _mapProvider(Map<String, dynamic>.from(res)) : null;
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
    TrafficSample? last;
    late final StreamController<TrafficSample> controller;
    controller = StreamController<TrafficSample>(
      onListen: () {
        final period = Duration(milliseconds: intervalMs ?? 1000);
        timer = Timer.periodic(period, (_) async {
          try {
            final current = await channel.call(
              'traffic.current',
              arguments: {'only-proxy': onlyProxy},
            );
            final total = await channel.call(
              'traffic.total',
              arguments: {'only-proxy': onlyProxy},
            );
            if (current is Map && !controller.isClosed) {
              final cur = Map<String, dynamic>.from(current);
              final tot = total is Map
                  ? Map<String, dynamic>.from(total)
                  : const <String, dynamic>{};
              final sample = TrafficSample(
                up: (cur['up'] as num?)?.toInt() ?? 0,
                down: (cur['down'] as num?)?.toInt() ?? 0,
                totalUp: ((tot['up'] ?? cur['totalUp']) as num?)?.toInt() ?? 0,
                totalDown:
                    ((tot['down'] ?? cur['totalDown']) as num?)?.toInt() ?? 0,
              );
              if (changesOnly &&
                  last != null &&
                  last!.up == sample.up &&
                  last!.down == sample.down &&
                  last!.totalUp == sample.totalUp &&
                  last!.totalDown == sample.totalDown) {
                return;
              }
              last = sample;
              controller.add(sample);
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

  ConnectionInfo _mapConnection(Map<String, dynamic> raw) {
    final key = raw['id']?.toString() ?? '';
    final id = _connectionIds.putIfAbsent(key, () {
      final assigned = _nextConnectionId++;
      _connectionKeys[assigned] = key;
      return assigned;
    });
    final metadata = raw['metadata'] is Map
        ? Map<String, dynamic>.from(raw['metadata'] as Map)
        : const <String, dynamic>{};
    final startRaw = raw['start']?.toString();
    final startMs = startRaw == null
        ? 0
        : (DateTime.tryParse(startRaw)?.millisecondsSinceEpoch ?? 0);
    int parsePort(Object? value) => value is num
        ? value.toInt()
        : (int.tryParse(value?.toString() ?? '') ?? 0);
    List<String>? optStrings(Object? value) =>
        value is List ? value.map((e) => e.toString()).toList() : null;

    return ConnectionInfo(
      id: id,
      start: startMs,
      network: metadata['network']?.toString() ?? '',
      sourceIp: metadata['sourceIP']?.toString() ?? '',
      sourcePort: parsePort(metadata['sourcePort']),
      destinationIp: metadata['destinationIP']?.toString(),
      destinationPort: parsePort(metadata['destinationPort']),
      host: metadata['host']?.toString(),
      sniffHost: metadata['sniffHost']?.toString(),
      inboundType: metadata['type']?.toString() ?? '',
      inboundIp: metadata['inboundIP']?.toString(),
      inboundPort: metadata['inboundPort'] == null
          ? null
          : parsePort(metadata['inboundPort']),
      inboundName: metadata['inboundName']?.toString(),
      inboundUser: metadata['inboundUser']?.toString(),
      dnsMode: metadata['dnsMode']?.toString(),
      uid: (metadata['uid'] as num?)?.toInt(),
      process: metadata['process']?.toString(),
      processPath: metadata['processPath']?.toString(),
      remoteDestination: metadata['remoteDestination']?.toString(),
      sourceGeoIp: optStrings(metadata['sourceGeoIP']),
      destinationGeoIp: optStrings(metadata['destinationGeoIP']),
      sourceAsn: metadata['sourceASN']?.toString(),
      destinationAsn: metadata['destinationASN']?.toString(),
      specialRules: metadata['specialRules']?.toString(),
      specialProxy: metadata['specialProxy']?.toString(),
      chains: optStrings(raw['chains']) ?? const [],
      providerChains: optStrings(raw['providerChains']) ?? const [],
      rule: raw['rule']?.toString() ?? '',
      rulePayload: raw['rulePayload']?.toString() ?? '',
      ruleIndex: (raw['ruleIndex'] as num?)?.toInt(),
      upload: (raw['upload'] as num?)?.toInt() ?? 0,
      download: (raw['download'] as num?)?.toInt() ?? 0,
    );
  }

  @override
  Stream<ConnectionUpdate> watchConnections({
    int? maxBatchMs,
    bool counters = true,
  }) {
    Timer? timer;
    late final StreamController<ConnectionUpdate> controller;
    Future<void> poll() async {
      try {
        final res = await channel.call('connection.list');
        if (controller.isClosed) return;
        final rawList = res is Map ? res['connections'] : null;
        final connections = <ConnectionInfo>[];
        if (rawList is List) {
          for (final item in rawList.whereType<Map>()) {
            connections.add(_mapConnection(Map<String, dynamic>.from(item)));
          }
        }
        if (!controller.isClosed) {
          controller.add(ConnectionsReset(ConnectionSnapshot(connections)));
        }
      } catch (_) {
        // Ignore transient polling failures while core restarts.
      }
    }

    controller = StreamController<ConnectionUpdate>(
      onListen: () {
        unawaited(poll());
        final ms = (maxBatchMs ?? 1000).clamp(1000, 10000);
        timer = Timer.periodic(Duration(milliseconds: ms), (_) {
          unawaited(poll());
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
  Future<void> closeConnections({List<int>? ids}) async {
    if (ids == null || ids.isEmpty) {
      await channel.call('connection.closeAll');
      return;
    }
    for (final id in ids) {
      final uuid = _connectionKeys[id];
      if (uuid == null || uuid.isEmpty) continue;
      await channel.call('connection.close', arguments: {'id': uuid});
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
  }) => _events.stream
      .map(
        (batch) => batch.where((event) {
          if (event is DelayEvent) return delays;
          return state;
        }).toList(),
      )
      .where((batch) => batch.isNotEmpty);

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
      arguments: {'proxy-name': proxy, 'urls': urls, 'timeout': timeout},
      timeout: guard,
    );
    if (res is Map) {
      final m = Map<String, dynamic>.from(res);
      return OutboundIp(
        url: m['url']?.toString() ?? (urls.isNotEmpty ? urls.first : ''),
        body: m['body']?.toString() ?? '',
        delay: (m['delay'] as num?)?.toInt() ?? -1,
        chains: m['chains'] is List
            ? (m['chains'] as List).map((e) => e.toString()).toList()
            : const [],
        error: m['error']?.toString(),
        route: m['route']?.toString(),
        reused: m['reused'] == true,
        stamp: _mapRouteStamp(m),
      );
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
      arguments: {'proxy-name': proxy, 'names': names, 'timeout': timeout},
      timeout: guard,
    );
    if (res is List) {
      return res.whereType<Map>().map((e) {
        final m = Map<String, dynamic>.from(e);
        return ServiceItem(
          name: m['name']?.toString() ?? '',
          status: m['status']?.toString() ?? '',
          region: m['region']?.toString() ?? '',
          ip: m['ip']?.toString() ?? '',
          delay: (m['delay'] as num?)?.toInt() ?? 0,
          chains: m['chains'] is List
              ? (m['chains'] as List).map((v) => v.toString()).toList()
              : const [],
          checkedAt:
              ((m['checked-at'] ?? m['checkedAt']) as num?)?.toInt() ?? 0,
          stamp: _mapRouteStamp(m),
        );
      }).toList();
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
