import java.nio.file.Path;
import java.util.Set;
import java.util.StringJoiner;
import jdk.jfr.consumer.*;

/** Offline, bounded-memory projection. Raw recordings and this numeric/stack output stay local. */
public class JfrProbe {
    static final Set<String> EVENTS = Set.of("jdk.GCPhasePause", "jdk.GarbageCollection", "jdk.SafepointBegin",
            "jdk.JavaMonitorEnter", "jdk.ThreadPark", "jdk.SocketRead", "jdk.SocketWrite",
            "jdk.FileRead", "jdk.FileWrite", "jdk.FileForce", "jdk.ExecutionSample", "jdk.NativeMethodSample");

    static String quote(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n").replace("\r", "\\r") + "\"";
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("local recording path");
        try (var file = new RecordingFile(Path.of(args[0]))) {
            while (file.hasMoreEvents()) {
                var event = file.readEvent();
                String type = event.getEventType().getName();
                if (!EVENTS.contains(type)) continue;
                RecordedThread thread = event.getThread();
                if (thread == null && event.hasField("sampledThread")) thread = event.getThread("sampledThread");
                StringJoiner stack = new StringJoiner(",", "[", "]");
                var trace = event.getStackTrace();
                if (trace != null) {
                    int count = 0;
                    for (var frame : trace.getFrames()) {
                        if (count++ == 8) break;
                        stack.add(quote(frame.getMethod().getType().getName() + "." + frame.getMethod().getName()));
                    }
                }
                String lock = event.hasField("monitorClass") ? event.getClass("monitorClass").getName() : "";
                RecordedThread owner = event.hasField("previousOwner") ? event.getThread("previousOwner") : null;
                System.out.println("{\"type\":" + quote(type) + ",\"epoch_ns\":" +
                        (event.getStartTime().getEpochSecond() * 1_000_000_000L + event.getStartTime().getNano()) +
                        ",\"duration_ms\":" + event.getDuration().toNanos() / 1e6 +
                        ",\"thread\":" + quote(thread == null ? "" : thread.getJavaName() == null ? thread.getOSName() : thread.getJavaName()) +
                        ",\"lock_class\":" + quote(lock) + ",\"previous_owner\":" + quote(owner == null ? "" : owner.getJavaName() == null ? owner.getOSName() : owner.getJavaName()) +
                        ",\"stack\":" + stack + "}");
            }
        }
    }
}
