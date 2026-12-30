import com.google.cloud.storage.StorageException;
import com.google.gson.Gson;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;

/** Result reporting for the client matrix, see ../../PROTOCOL.md. */
class Harness {
  interface Body {
    void run() throws Throwable;
  }

  /** Ends a feature with another status than pass or fail. */
  static class Verdict extends RuntimeException {
    final String status;

    Verdict(String status, String reason) {
      super(reason);
      this.status = status;
    }
  }

  private record Feature(String id, String note, Body body) {}

  private static final List<Feature> features = new ArrayList<>();
  private static final Gson gson = new Gson();

  static void feature(String id, Body body) {
    feature(id, null, body);
  }

  static void feature(String id, String note, Body body) {
    features.add(new Feature(id, note, body));
  }

  static void na(String id, String reason) {
    feature(id, () -> { throw new Verdict("na", reason); });
  }

  static void blocked(String id, String reason) {
    feature(id, () -> { throw new Verdict("blocked", reason); });
  }

  static void emit(String kind, Object value) {
    System.out.println("@" + kind + " " + (value instanceof String s ? s : gson.toJson(value)));
  }

  private static void run(Feature f) {
    Map<String, Object> res = new LinkedHashMap<>(Map.of("feature", f.id));
    long start = System.nanoTime();
    try {
      f.body.run();
      res.put("status", "pass");
      if (f.note != null) res.put("note", f.note);
    } catch (Verdict v) {
      res.put("status", v.status);
      res.put("reason", v.getMessage());
    } catch (Throwable t) {
      synchronized (System.err) {
        System.err.println("--- " + f.id);
        t.printStackTrace();
      }
      res.put("status", "fail");
      res.put("reason", t.toString());
    }
    res.put("ms", (System.nanoTime() - start) / 1e6);
    emit("matrix", res);
  }

  static void runAll() {
    try (var pool = Executors.newFixedThreadPool(8)) {
      for (Feature f : features) pool.submit(() -> run(f));
    }
  }

  /** Prints the public methods of the classes and of the public classes nested in them. */
  static void surface(Class<?>... classes) {
    for (Class<?> c : classes) {
      String name = c.getName().substring(c.getPackageName().length() + 1).replace('$', '.');
      for (Method m : c.getMethods()) {
        boolean own = m.getDeclaringClass().getName().startsWith("com.google.cloud.");
        boolean plumbing = m.isBridge() || m.isSynthetic() || !Modifier.isPublic(m.getModifiers());
        if (own && !plumbing && !List.of("equals", "hashCode", "toString").contains(m.getName())) emit("surface", name + "." + m.getName());
      }
      surface(c.getClasses());
    }
  }

  static void eq(Object got, Object want) {
    if (!Objects.deepEquals(got, want)) throw new AssertionError("got " + show(got) + ", want " + show(want));
  }

  private static String show(Object o) {
    return o instanceof byte[] b ? b.length > 40 ? b.length + " bytes" : new String(b) : String.valueOf(o);
  }

  static void check(boolean ok, String what) {
    if (!ok) throw new AssertionError(what);
  }

  /** Runs independent checks and reports all that fail, not only the first. */
  static void all(Body... checks) {
    var failed = new ArrayList<Throwable>();
    for (Body c : checks) {
      try {
        c.run();
      } catch (Throwable t) {
        t.printStackTrace();
        failed.add(t);
      }
    }
    if (!failed.isEmpty()) throw new AssertionError(failed.stream().map(Throwable::getMessage).toList().toString());
  }

  static List<Object> tuple(Object... values) {
    return Arrays.asList(values);
  }

  /** Expects a StorageException with the HTTP status, possibly wrapped by a channel or a future. */
  static StorageException raises(int code, Body body) {
    try {
      body.run();
    } catch (Throwable t) {
      for (Throwable c = t; c != null; c = c.getCause()) if (c instanceof StorageException e && e.getCode() == code) return e;
      throw new AssertionError("expected HTTP " + code + ", got " + t, t);
    }
    throw new AssertionError("expected HTTP " + code + ", but the call succeeded");
  }
}
