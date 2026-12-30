<?php
// Result reporting for the client matrix, see ../PROTOCOL.md.

use Google\ApiCore\ApiException;
use Google\Cloud\Core\Exception as Gx;

class NotAvailable extends Exception {}
class Blocked extends Exception {}

$features = [];

function feature(string $name, callable $fn, ?string $note = null): void
{
    global $features;
    $features[$name] = [$fn, $note];
}

function na(string $name, string $reason): void
{
    feature($name, fn() => throw new NotAvailable($reason));
}

function blocked(string $name, string $reason): void
{
    feature($name, fn() => throw new Blocked($reason));
}

function emit(string $kind, string|array $value): void
{
    echo "@$kind ", is_string($value) ? $value : json_encode($value, JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_INVALID_UTF8_SUBSTITUTE), "\n";
}

function run(): void
{
    global $features;
    // Warnings (e.g. of a failing gs:// function) are errors unless silenced with @.
    set_error_handler(fn($no, $msg, $file, $line) => error_reporting() & $no ? throw new ErrorException($msg, 0, $no, $file, $line) : false);
    foreach ($features as $name => [$fn, $note]) {
        $res = ['feature' => $name, 'status' => 'pass'];
        $start = hrtime(true);
        try {
            $fn();
            $res += $note ? ['note' => $note] : [];
        } catch (NotAvailable $e) {
            $res = ['status' => 'na', 'reason' => $e->getMessage()] + $res;
        } catch (Blocked $e) {
            $res = ['status' => 'blocked', 'reason' => $e->getMessage()] + $res;
        } catch (Throwable $e) {
            fwrite(STDERR, "---- $name\n$e\n");
            $res = ['status' => 'fail', 'reason' => $e::class . " {$e->getCode()} (line " . line($e) . "): {$e->getMessage()}"] + $res;
        }
        $res['ms'] = round((hrtime(true) - $start) / 1e6, 1);
        emit('matrix', $res);
    }
}

/** The line of suite.php where the exception passed through. */
function line(Throwable $e): int
{
    foreach ([['file' => $e->getFile(), 'line' => $e->getLine()], ...$e->getTrace()] as $f) {
        if (basename($f['file'] ?? '') === 'suite.php') {
            return $f['line'];
        }
    }
    return 0;
}

function surface(string ...$classes): void
{
    foreach ($classes as $c) {
        $r = new ReflectionClass($c);
        foreach ($r->getMethods(ReflectionMethod::IS_PUBLIC) as $m) {
            if (!str_starts_with($m->name, '__')) {
                emit('surface', "{$r->getShortName()}.{$m->name}");
            }
        }
    }
}

/** Expects a service error with this HTTP status or gRPC code. */
function raises(int $code, callable $fn): Gx\ServiceException|ApiException
{
    try {
        $fn();
    } catch (Gx\ServiceException|ApiException $e) {
        eq($e->getCode(), $code);
        return $e;
    }
    throw new Exception("expected an error with status $code");
}

function throws(string $class, callable $fn): Throwable
{
    try {
        $fn();
    } catch (Throwable $e) {
        return $e instanceof $class ? $e : throw $e;
    }
    throw new Exception("expected $class");
}

/** Strict equality, except that the order of keys in maps does not matter. */
function eq(mixed $got, mixed $want): void
{
    if (sorted($got) !== sorted($want)) {
        $short = fn($v) => is_string($v) && strlen($v) > 200 ? strlen($v) . ' bytes, md5 ' . md5($v) : $v;
        $show = function ($v) use ($short) {
            is_array($v) ? array_walk_recursive($v, function (&$x) use ($short) { $x = $short($x); }) : $v = $short($v);
            return var_export($v, true);
        };
        throw new Exception('got ' . $show($got) . ', want ' . $show($want));
    }
}

function sorted(mixed $v): mixed
{
    if (is_array($v)) {
        $v = array_map('sorted', $v);
        array_is_list($v) || ksort($v);
    }
    return $v;
}

function ok(mixed $cond, string $what): void
{
    if (!$cond) {
        throw new Exception("not true: $what");
    }
}
