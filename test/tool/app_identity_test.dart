import 'dart:io';

import 'package:fl_clash/common/constant.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:yaml/yaml.dart';

String _read(String path) => File(path).readAsStringSync();

YamlMap _yaml(String path) => loadYaml(_read(path)) as YamlMap;

const _productName = 'FlClashX';
const _productPackage = 'com.follow.clashx';

void main() {
  test('the app keeps its name', () {
    // Keep constant.dart appName as FlClash for subscription UA & Helper socket checks.
    expect(appName, 'FlClash');
    final installer = _yaml('windows/packaging/exe/make_config.yaml');
    expect(
      installer['display_name'],
      _productName,
      reason: 'the installer repoints the autostart Run value by this name',
    );
  });

  test('macOS names and labels the bundle as the package', () {
    expect(
      _read('macos/Runner/Configs/AppInfo.xcconfig'),
      contains('PRODUCT_NAME = $_productName\n'),
    );
    expect(
      _read('macos/Runner/Configs/AppInfo.xcconfig'),
      contains('PRODUCT_BUNDLE_IDENTIFIER = $_productPackage\n'),
    );
    expect(
      'INFOPLIST_KEY_CFBundleDisplayName = $_productName;'
          .allMatches(_read('macos/Runner.xcodeproj/project.pbxproj'))
          .length,
      3,
    );
    expect(
      _yaml('build_config.yaml')['core_bundle_id'],
      '$_productPackage.core',
    );
    final dmg = _yaml('macos/packaging/dmg/make_config.yaml');
    expect(dmg['title'], _productName);
    expect(
      (dmg['contents'] as YamlList).map((item) => item['path']),
      contains('$_productName.app'),
    );
  });

  test('Windows names the installer, folders and data directory', () {
    const productDirectory = _productName;
    const binary = _productName;
    expect(
      _read('windows/CMakeLists.txt'),
      contains('set(BINARY_NAME "$binary")'),
    );
    final runner = _read('windows/runner/Runner.rc');
    expect(runner, contains('"FileDescription", "$_productName"'));
    expect(runner, contains('"ProductName", "$productDirectory"'));
    expect(runner, contains('"OriginalFilename", "$binary.exe"'));
    expect(runner, contains('"InternalName", "$_productName"'));
    expect(
      _read('windows/runner/main.cpp'),
      contains('window.Create(L"$_productName"'),
    );

    final installer = _yaml('windows/packaging/exe/make_config.yaml');
    expect(installer['app_name'], _productName);
    expect(installer['display_name'], _productName);
    expect(installer['executable_name'], '$binary.exe');
    expect(installer['app_id'], '728B3532-C74B-4870-9068-BE70FE12A3E6');
    expect(installer['install_dir_name'], isNull);
    expect(
      _read('windows/packaging/exe/inno_setup.iss'),
      contains(
        r'{userappdata}\com.follow\'
        '$productDirectory',
      ),
    );
  });

  test('Linux installs under the app binary and package names', () {
    expect(
      _read('linux/CMakeLists.txt'),
      contains('set(BINARY_NAME "$_productName")'),
    );
    expect(
      _read('linux/CMakeLists.txt'),
      contains('set(APPLICATION_ID "$_productPackage")'),
    );
    expect(
      '"$_productName"'
          .allMatches(_read('linux/runner/my_application.cc'))
          .length,
      2,
    );
    for (final format in ['deb', 'rpm', 'appimage']) {
      final config = _yaml('linux/packaging/$format/make_config.yaml');
      expect(config['display_name'], _productName, reason: format);
      expect(config['generic_name'], _productName, reason: format);
    }
    expect(
      _yaml('linux/packaging/deb/make_config.yaml')['package_name'],
      _productName,
    );
    expect(
      _yaml('linux/packaging/rpm/make_config.yaml')['package_name'],
      isNull,
    );
  });

  test('Android installs and labels the launcher as the app', () {
    expect(
      _read('android/common/src/main/res/values/strings.xml'),
      contains('<string name="app_name">$_productName</string>'),
    );
    expect(
      _read('android/app/build.gradle.kts'),
      contains('applicationId = "$_productPackage"'),
    );
  });
}
