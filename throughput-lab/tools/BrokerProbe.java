import java.io.PrintWriter;
import java.lang.management.ManagementFactory;
import java.util.*;
import javax.management.*;
import javax.management.openmbean.CompositeData;
import javax.management.remote.*;

/** Standalone JDK tool. Only fixed numeric attributes are read; no configuration or environment. */
public class BrokerProbe {
    static final Set<String> STAGES = Set.of("TotalTimeMs", "RequestQueueTimeMs", "LocalTimeMs",
            "RemoteTimeMs", "ResponseQueueTimeMs", "ResponseSendTimeMs", "ThrottleTimeMs");
    static final String[] HISTOGRAM = {"Count", "Mean", "Max", "50thPercentile", "95thPercentile", "99thPercentile"};

    static void read(MBeanServerConnection server, ObjectName bean, String prefix,
                     String[] attributes, Map<String, Number> result) throws Exception {
        for (Object item : server.getAttributes(bean, attributes)) {
            Attribute attribute = (Attribute) item;
            Object value = attribute.getValue();
            if (value instanceof Number number && Double.isFinite(number.doubleValue()))
                result.put(prefix + "." + attribute.getName(), number);
        }
    }

    static Map<String, Number> sample(MBeanServerConnection server) throws Exception {
        Map<String, Number> values = new TreeMap<>();
        for (ObjectName bean : server.queryNames(new ObjectName("kafka.network:type=RequestMetrics,request=Produce,*"), null)) {
            String stage = bean.getKeyProperty("name");
            if (STAGES.contains(stage)) {
                // These histograms aggregate all Produce versions and both synthetic producers.
                String version = bean.getKeyProperty("version");
                read(server, bean, "produce." + stage + (version == null ? "" : ".v" + version), HISTOGRAM, values);
            }
        }
        for (ObjectName bean : server.queryNames(new ObjectName("java.lang:type=GarbageCollector,*"), null))
            read(server, bean, "gc." + bean.getKeyProperty("name"), new String[]{"CollectionCount", "CollectionTime"}, values);
        read(server, new ObjectName("java.lang:type=Runtime"), "runtime", new String[]{"StartTime", "Uptime"}, values);
        read(server, new ObjectName("java.lang:type=OperatingSystem"), "os", new String[]{"ProcessCpuTime", "ProcessCpuLoad"}, values);
        CompositeData heap = (CompositeData) server.getAttribute(new ObjectName("java.lang:type=Memory"), "HeapMemoryUsage");
        values.put("heap.used", (Number) heap.get("used"));
        return values;
    }

    static String json(Map<String, Number> values) {
        StringJoiner result = new StringJoiner(",", "{", "}");
        values.forEach((key, value) -> result.add("\"" + key.replace("\\", "\\\\").replace("\"", "\\\"") + "\":" + value));
        return result.toString();
    }

    public interface PrivateMBean { String getSecret(); }
    public static class Private implements PrivateMBean {
        boolean accessed;
        public String getSecret() { accessed = true; return "must-not-read"; }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 1 && args[0].equals("--self-test")) {
            var server = ManagementFactory.getPlatformMBeanServer();
            var forbidden = new Private();
            server.registerMBean(forbidden, new ObjectName("kafka.network:type=RequestMetrics,request=Produce,name=Private"));
            var values = sample(server);
            if (forbidden.accessed || !values.containsKey("heap.used") || json(values).contains("must-not-read"))
                throw new AssertionError("numeric whitelist failed");
            System.out.println("BrokerProbe numeric whitelist passed");
            return;
        }
        if (args.length != 3) throw new IllegalArgumentException("URL output interval_ms (fixed numeric metrics only)");
        try (var connector = JMXConnectorFactory.connect(new JMXServiceURL(args[0]));
             var out = new PrintWriter(args[1])) {
            var server = connector.getMBeanServerConnection();
            System.out.println("READY");
            System.out.flush();
            for (;;) {
                long start = System.currentTimeMillis();
                var values = sample(server);
                long end = System.currentTimeMillis();
                out.println("{\"request_epoch_ms\":" + start + ",\"response_epoch_ms\":" + end + ",\"metrics\":" + json(values) + "}");
                out.flush();
                if (out.checkError()) throw new IllegalStateException("probe output failed");
                Thread.sleep(Math.max(1, Long.parseLong(args[2]) - (end - start)));
            }
        }
    }
}
