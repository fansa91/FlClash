import 'dart:io';

import 'package:logging/logging.dart';
import 'package:path/path.dart' as p;
import 'package:yaml/yaml.dart';

final _log = Logger('options');

class BuildConfig {
  const BuildConfig({
    required this.concordDir,
    required this.coreDir,
    required this.coreName,
    required this.tags,
    required this.goLdflags,
    required this.coreVersion,
    required this.coreBundleId,
    required this.productName,
    required this.helperDir,
  });

  final String concordDir;
  final String coreDir;
  final String coreName;
  final String tags;
  final String goLdflags;
  final String coreVersion;
  final String coreBundleId;
  final String productName;
  final String helperDir;

  static const _defaults = BuildConfig(
    concordDir: 'concord',
    coreDir: 'core',
    coreName: 'FlClashCore',
    tags: 'with_gvisor',
    goLdflags: '-w -s',
    coreVersion: '',
    coreBundleId: 'com.follow.clash.core',
    productName: 'FlClash',
    helperDir: 'services/helper',
  );

  static BuildConfig load({required String rootDir}) {
    final file = File(p.join(rootDir, 'build_config.yaml'));
    if (!file.existsSync()) {
      _log.fine('No build_config.yaml found, using defaults');
      return _defaults;
    }
    final yaml = loadYaml(file.readAsStringSync()) as YamlMap?;
    if (yaml == null) return _defaults;
    return BuildConfig(
      concordDir: yaml['concord_dir'] as String? ?? _defaults.concordDir,
      coreDir: yaml['core_dir'] as String? ?? _defaults.coreDir,
      coreName: yaml['core_name'] as String? ?? _defaults.coreName,
      tags: yaml['tags'] as String? ?? _defaults.tags,
      goLdflags: yaml['go_ldflags'] as String? ?? _defaults.goLdflags,
      coreVersion: yaml['core_version'] as String? ?? _defaults.coreVersion,
      coreBundleId: yaml['core_bundle_id'] as String? ?? _defaults.coreBundleId,
      productName: yaml['product_name'] as String? ?? _defaults.productName,
      helperDir: yaml['helper_dir'] as String? ?? _defaults.helperDir,
    );
  }

  Map<String, String> toFingerprintMap() => {
    'concord_dir': concordDir,
    'core_dir': coreDir,
    'core_name': coreName,
    'tags': tags,
    'go_ldflags': goLdflags,
    'core_version': coreVersion,
    'core_bundle_id': coreBundleId,
    'product_name': productName,
    'helper_dir': helperDir,
  };
}
