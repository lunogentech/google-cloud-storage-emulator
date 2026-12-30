/// Prints the @sdk and @surface lines, by reflection over what the package exports.
/// Runs at image build time: the compiled suite has no dart:mirrors.
library;

import 'dart:convert';
import 'dart:io';
import 'dart:mirrors';

// ignore_for_file: unused_import
import 'package:google_cloud_rpc/retry.dart';
import 'package:google_cloud_storage/google_cloud_storage.dart';

String name(Symbol s) => MirrorSystem.getName(s);

/// Object's own members, plus what every value class has.
const plumbing = {'hashCode', 'toString', '=='};

void exported(LibraryMirror lib, bool Function(String) visible, Set<String> out) {
  for (final d in lib.declarations.values) {
    final n = name(d.simpleName);
    if (d.isPrivate || !visible(n)) continue;
    if (d is MethodMirror || d is VariableMirror) out.add(n);
    if (d is! ClassMirror) continue;
    for (final m in d.declarations.values) {
      final member = name(m.simpleName).replaceAll('=', '');
      if (m.isPrivate || plumbing.contains(name(m.simpleName)) || (m is MethodMirror && m.isConstructor)) continue;
      out.add('$n.$member');
    }
  }
  for (final dep in lib.libraryDependencies.where((d) => d.isExport)) {
    bool shown(String n) => dep.combinators.every((c) => c.isShow == c.identifiers.map(name).contains(n));
    exported(dep.targetLibrary!, (n) => visible(n) && shown(n), out);
  }
}

void main() {
  final lock = File('pubspec.lock').readAsStringSync();
  final version = RegExp(r'^  google_cloud_storage:\n(?:    .*\n)*?    version: "(.*)"', multiLine: true).firstMatch(lock)![1];
  print('@sdk ${jsonEncode({'name': 'google_cloud_storage', 'version': version})}');
  final out = <String>{};
  for (final uri in ['package:google_cloud_storage/google_cloud_storage.dart', 'package:google_cloud_rpc/retry.dart']) {
    exported(currentMirrorSystem().libraries[Uri.parse(uri)]!, (_) => true, out);
  }
  (out.toList()..sort()).forEach((m) => print('@surface $m'));
}
