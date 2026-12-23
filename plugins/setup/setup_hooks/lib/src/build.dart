import 'dart:io';

import 'package:crypto/crypto.dart';
import 'package:logging/logging.dart';
import 'package:path/path.dart' as p;

import 'artifact_set.dart';
import 'build_cache.dart';
import 'fingerprint.dart';
import 'options.dart';
import 'rust_builder.dart';
import 'target.dart';
import 'util.dart';

final _log = Logger('setup_hooks');

class BuildRequest {
  const BuildRequest({
    required this.rootDir,
    required this.target,
    this.harnessDir,
  });

  final String rootDir;
  final Target target;

  final String? harnessDir;
}

class BuildReport {
  const BuildReport({
    required this.inputs,
    required this.inputDirectories,
    required this.outputDirectory,
    required this.current,
  });

  final List<String> inputs;

  /// Directories whose listing the build read, so a file added there reruns
  /// the hook.
  final List<String> inputDirectories;

  /// The published set; a directory dependency hashes child names, so a
  /// member removed from it reruns the hook.
  final String outputDirectory;

  /// The pointer installers read to choose the set.
  final String current;
}

Future<BuildReport> buildPlatform(BuildRequest request) async {
  final stopwatch = Stopwatch()..start();
  final target = request.target;
  final rootDir = request.rootDir;
  final config = BuildConfig.load(rootDir: rootDir);
  final cache = BuildCache(rootDir: rootDir);
  final harnessInputs = switch (request.harnessDir) {
    null => const <String>[],
    final dir => collectPackageInputs(dir),
  };

  return cache.locked(target.key, () async {
    final corePath = p.join(rootDir, config.coreDir);
    final ext = target.executableExtension;
    final coreFileName = '$coreName$ext';
    final stagingDir = p.join(
      rootDir,
      '.dart_tool',
      'setup_build_cache',
      'go-core',
      target.key,
    );
    ensureDir(stagingDir);
    final coreBinary = p.join(stagingDir, coreFileName);

    const versionSymbol = 'github.com/metacubex/mihomo/constant.Version';
    final ldflags = [
      config.goLdflags,
      if (config.coreVersion.isNotEmpty)
        '-X $versionSymbol=${config.coreVersion}',
    ].join(' ').trim();

    final goArgs = [
      'build',
      '-trimpath',
      if (ldflags.isNotEmpty) '-ldflags=$ldflags',
      if (config.tags.isNotEmpty) '-tags=${config.tags}',
      '-o',
      coreBinary,
      './cmd/core',
    ];
    final goEnv = {
      'GOOS': target.goos,
      'GOARCH': target.goarch,
      'CGO_ENABLED': '0',
    };

    _log.info('Building Go/mihomo Core: $target');
    await runCommandStream(
      'go',
      goArgs,
      workingDirectory: corePath,
      environment: goEnv,
    );

    final coreSha256 = sha256
        .convert(File(coreBinary).readAsBytesSync())
        .toString();

    final configFile = p.join(rootDir, 'build_config.yaml');
    final inputs = {
      p.join(corePath, 'go.mod'),
      p.join(corePath, 'go.sum'),
      ...harnessInputs,
      if (File(configFile).existsSync()) configFile,
    };
    final files = {coreFileName: coreBinary};

    if (target.hasHelper) {
      final helper = await RustBuilder(
        rootDir: rootDir,
        config: config,
        cache: cache,
        harnessInputs: harnessInputs,
      ).build(target, coreSha256, '');
      files['$helperName$ext'] = helper.path;
      inputs.addAll(helper.inputs);
    }

    final set = await publishSet(
      p.join(rootDir, artifactsDir, target.key),
      files,
      coreSha256: target.hasHelper ? coreSha256 : null,
    );
    _log.info('Done in ${stopwatch.elapsed}: $set');
    return BuildReport(
      inputs: inputs.toList()..sort(),
      inputDirectories: [corePath],
      outputDirectory: set,
      current: p.join(p.dirname(set), currentName),
    );
  });
}
