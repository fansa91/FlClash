import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:fl_clash/common/recipe.dart';
import 'package:fl_clash/core/api/core_api.dart';
import 'package:fl_clash/core/api/errors.dart';
import 'package:fl_clash/core/api/frame_channel.dart';
import 'package:fl_clash/core/go_core_api.dart';
import 'package:fl_clash/core/legacy/legacy_channel.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  late _FakeFrameChannel frames;
  late LegacyGoChannel legacy;
  late GoCoreApi api;

  setUp(() {
    frames = _FakeFrameChannel();
    legacy = LegacyGoChannel(frames);
    api = GoCoreApi(legacy);
  });

  tearDown(() async {
    api.dispose();
    await legacy.close();
    await frames.close();
  });

  test('patchConfig sends host settings to the Go core', () async {
    Object? arguments;
    frames.onRequest = (request, reply) {
      expect(request['method'], 'config.update');
      arguments = request['arguments'];
      reply(null);
    };

    Future<Map<String, Object?>> patchCors(bool enabled) async {
      await api.patchConfig(
        ConfigPatch(
          host: HostSettings(
            externalController: '127.0.0.1:9090',
            secret: 'secret',
            externalControllerCors: ControllerCorsArg(
              allowOrigins: enabled ? const ['*'] : const [],
              allowPrivateNetwork: enabled,
            ),
            hostCredential: 'credential',
          ),
        ),
      );
      return arguments! as Map<String, Object?>;
    }

    final on = await patchCors(true);
    expect(on['external-controller'], '127.0.0.1:9090');
    expect(on['secret'], 'secret');
    expect(on['host-credential'], 'credential');
    expect(on['external-controller-cors'], {
      'allow-origins': ['*'],
      'allow-private-network': true,
    });

    final off = await patchCors(false);
    expect(off['external-controller-cors'], {
      'allow-origins': isEmpty,
      'allow-private-network': false,
    });
  });

  test('previewProfile builds counts, outbound refs and digest', () async {
    final methods = <String>[];
    frames.onRequest = (request, reply) {
      final method = request['method'] as String;
      methods.add(method);
      switch (method) {
        case 'config.validate':
          reply(null);
        case 'profile.base':
          reply({
            'config': {
              'dns': {'enable': true},
            },
            'digest': 'abc123',
            'rules': 12,
            'match-rules': ['MATCH,Proxy'],
          });
        case 'profile.outbounds':
          reply({
            'proxies': [
              {'name': 'node-a', 'type': 'Shadowsocks'},
            ],
            'proxy-groups': [
              {'name': 'Proxy', 'type': 'Selector'},
            ],
          });
        default:
          throw StateError('unexpected method $method');
      }
    };

    const recipe = Recipe(
      source: '/tmp/profile.yaml',
      patch: [
        PatchEntry.prepend(
          ['rules'],
          ['DOMAIN,example.com,DIRECT', 'MATCH,Proxy'],
        ),
        PatchEntry.replace(['dns', 'enable'], false),
      ],
    );
    final preview = await api.previewProfile(recipe);

    expect(preview.proxies.map((e) => e.name), ['node-a']);
    expect(preview.proxyGroups.map((e) => e.name), ['Proxy']);
    expect(preview.rules, 14);
    expect(preview.matchRules, ['MATCH,Proxy']);
    expect(preview.digest, 'abc123');
    expect(preview.document, isNull);
    expect(methods, isNot(contains('profile.build')));
  });

  test(
    'previewProfile with document builds merged document and cleans temp file',
    () async {
      final temp = File(
        '${Directory.systemTemp.path}/go_preview_${DateTime.now().microsecondsSinceEpoch}.yaml',
      );
      await temp.writeAsString('proxies: []\n');
      Map<String, dynamic>? buildArgs;

      frames.onRequest = (request, reply) {
        switch (request['method']) {
          case 'config.validate':
            reply(null);
          case 'profile.base':
            reply({
              'config': {
                'dns': {'enable': true},
              },
              'digest': 'def456',
              'rules': 5,
              'match-rules': const <String>[],
            });
          case 'profile.outbounds':
            reply({'proxies': const [], 'proxy-groups': const []});
          case 'profile.build':
            buildArgs = Map<String, dynamic>.from(request['arguments'] as Map);
            reply(temp.path);
          default:
            throw StateError('unexpected method');
        }
      };

      const recipe = Recipe(
        source: '/tmp/profile.yaml',
        patch: [
          PatchEntry.replace(['dns', 'enable'], false),
        ],
      );
      final preview = await api.previewProfile(recipe, document: true);

      expect(preview.document, 'proxies: []\n');
      expect(preview.rules, 5);
      expect(await temp.exists(), isFalse);
      expect(buildArgs?['path'], '/tmp/profile.yaml');
      final sentOverlay =
          jsonDecode(buildArgs?['overlay'] as String) as Map<String, dynamic>;
      expect((sentOverlay['dns'] as Map)['enable'], isFalse);
    },
  );

  test(
    'previewProfile throws rejected and skips stats on bad config',
    () async {
      final methods = <String>[];
      frames.onRequest = (request, reply) {
        methods.add(request['method'] as String);
        reply('invalid yaml');
      };

      await expectLater(
        api.previewProfile(const Recipe(source: '/tmp/bad.yaml')),
        throwsA(
          isA<CoreMethodException>().having((e) => e.kind, 'kind', 'rejected'),
        ),
      );
      expect(methods, ['config.validate']);
    },
  );

  test('watchDns decodes Go time.Time strings from message batches', () async {
    final next = api.watchDns().first;
    await Future<void>.delayed(Duration.zero);

    frames.pushEvent([
      {
        'type': 'dns',
        'data': {
          'id': 7,
          'domain': 'example.com',
          'type': 'A',
          'initiator': 'app',
          'upstream': 'https://doh.pub/dns-query',
          'cached': true,
          'answers': ['1.2.3.4'],
          'rcode': 'NOERROR',
          'delay': 12,
          'time': '2026-12-24T05:30:00.000Z',
        },
      },
    ]);

    final batch = await next;
    expect(batch.dropped, 0);
    expect(batch.entries, hasLength(1));
    final entry = batch.entries.single;
    expect(entry.id, 7);
    expect(entry.domain, 'example.com');
    expect(entry.answers, ['1.2.3.4']);
    expect(
      entry.time,
      DateTime.parse('2026-12-24T05:30:00.000Z').millisecondsSinceEpoch,
    );
  });

  test('loaded events trigger a debounced proxy list refresh', () async {
    var proxyListCalls = 0;
    frames.onRequest = (request, reply) {
      if (request['method'] == 'proxy.list') proxyListCalls++;
      reply({'all': const <String>[], 'proxies': const <String, Object?>{}});
    };

    frames.pushEvent([
      {'type': 'loaded', 'data': 'a'},
      {'type': 'loaded', 'data': 'b'},
    ]);
    expect(proxyListCalls, 0);
    await Future<void>.delayed(const Duration(milliseconds: 300));
    expect(proxyListCalls, 1);
  });
}

final class _FakeFrameChannel implements FrameChannel {
  final _frames = StreamController<Uint8List>.broadcast();
  final _events = StreamController<ChannelEvent>.broadcast();

  void Function(Map<String, dynamic> request, void Function(Object?) reply)?
  onRequest;

  @override
  Stream<Uint8List> get frames => _frames.stream;

  @override
  Stream<ChannelEvent> get events => _events.stream;

  @override
  int? get generation => 1;

  @override
  Future<int> waitUntilConnected(Duration timeout) async => 1;

  @override
  void send(List<int> frame) {
    final request = jsonDecode(utf8.decode(frame)) as Map<String, dynamic>;
    final reply = onRequest;
    if (reply == null) throw StateError('no onRequest handler');
    reply(request, (result) {
      _frames.add(
        Uint8List.fromList(
          utf8.encode(jsonEncode({'id': request['id'], 'result': result})),
        ),
      );
    });
  }

  void pushEvent(List<Map<String, Object?>> events) {
    _frames.add(
      Uint8List.fromList(
        utf8.encode(jsonEncode({'method': 'message', 'arguments': events})),
      ),
    );
  }

  @override
  Future<void> close() async {
    await _frames.close();
    await _events.close();
  }
}
