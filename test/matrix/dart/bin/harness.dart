/// Result reporting for the client matrix, see ../../PROTOCOL.md.
library;

import 'dart:convert';
import 'dart:io';

import 'package:collection/collection.dart';

final _features = <Future<void> Function()>[];

void _emit(Map<String, Object> result) => print('@matrix ${jsonEncode(result)}');

void feature(String name, Future<void> Function() fn, {String? note}) => _features.add(() async {
  final clock = Stopwatch()..start();
  double ms() => clock.elapsedMicroseconds / 1000;
  try {
    await fn();
    _emit({'feature': name, 'status': 'pass', 'note': ?note, 'ms': ms()});
  } catch (e, s) {
    stderr.writeln('$name: $e\n$s');
    // ServiceException.toString has the class of the HTTP status, e.g. ConflictException.
    _emit({'feature': name, 'status': 'fail', 'reason': '$e', 'ms': ms()});
  }
});

void na(String name, String reason) => _features.add(() async => _emit({'feature': name, 'status': 'na', 'reason': reason}));

/// Runs all features, a few at a time.
Future<void> run() async {
  final queue = _features.iterator;
  await Future.wait([
    for (var i = 0; i < 8; i++)
      () async {
        while (queue.moveNext()) {
          await queue.current();
        }
      }(),
  ]);
}

void check(bool ok, [String what = 'condition does not hold']) => ok ? null : throw StateError(what);

void eq(Object? got, Object? want) =>
    const DeepCollectionEquality().equals(got, want) ? null : throw StateError('got $got, want $want');

/// Expects [fn] to fail with a [T], and returns it.
Future<T> raises<T extends Object>(Future<Object?> Function() fn) async {
  try {
    await fn();
  } on T catch (e) {
    return e;
  }
  throw StateError('expected $T');
}
