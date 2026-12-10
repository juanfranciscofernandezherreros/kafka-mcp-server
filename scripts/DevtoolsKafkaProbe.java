import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;

/** Optional Windows-side diagnostic: same JDK HTTP/TLS client as devtools-kafka.
 * No Maven, downloads or dependencies. Never prints URL, body or topic names.
 */
class DevtoolsKafkaProbe {
    // Plain KEY=value .env entries, with optional matching quotes. Reject
    // interpolation in the selected values rather than silently testing another URL.
    static Map<String, String> readConfig(Path path) throws Exception {
        Map<String, String> values = new HashMap<>();
        if (Files.exists(path)) {
            for (String line : Files.readAllLines(path)) {
                line = line.replaceFirst("^\\uFEFF", "").strip();
                if (line.isEmpty() || line.startsWith("#")) continue;
                if (line.startsWith("export ")) line = line.substring(7).strip();
                int equals = line.indexOf('=');
                if (equals < 0) continue;
                String key = line.substring(0, equals).strip();
                if (!key.equals("KAFKA_REST_TOPICS_URL") &&
                        !key.equals("KAFKA_REST_IGNORE_SSL")) continue;
                String value = line.substring(equals + 1).strip();
                if (value.startsWith("\"") || value.startsWith("'")) {
                    int end = value.lastIndexOf(value.charAt(0));
                    if (end <= 0) throw new IllegalArgumentException("Invalid quoted .env value");
                    value = value.substring(1, end);
                } else {
                    value = value.replaceFirst("\\s+#.*$", "").strip();
                }
                values.put(key, value);
            }
        }
        for (String key : new String[]{"KAFKA_REST_TOPICS_URL", "KAFKA_REST_IGNORE_SSL"}) {
            String env = System.getenv(key);
            if (env != null) values.put(key, env);
        }
        if (values.values().stream().anyMatch(v -> v.contains("$"))) {
            throw new IllegalArgumentException("Use literal URL and SSL values for this comparison");
        }
        return values;
    }

    public static void main(String[] args) {
        try {
            System.out.println("WINDOWS JAVA: runtime=" + Runtime.version());
            Map<String, String> config = readConfig(Path.of(args.length == 0 ? ".env" : args[0]));
            String url = config.get("KAFKA_REST_TOPICS_URL");
            String flag = config.getOrDefault("KAFKA_REST_IGNORE_SSL", "false").strip().toLowerCase(java.util.Locale.ROOT);
            if (flag.isEmpty()) flag = "false";
            if (url == null || url.isBlank() || !("true".equals(flag) || "false".equals(flag))) {
                throw new IllegalArgumentException("Missing effective REST configuration");
            }
            URI base = URI.create(url);
            if (base.getHost() == null || base.getUserInfo() != null ||
                    base.getFragment() != null ||
                    !("http".equals(base.getScheme()) || "https".equals(base.getScheme()))) {
                throw new IllegalArgumentException("Invalid REST URL");
            }
            String path = base.getRawPath().replaceFirst("/+$", "");
            if (!path.endsWith("/topics")) path += "/topics";
            URI endpoint = URI.create(base.getScheme() + "://" + base.getRawAuthority() + path +
                    (base.getRawQuery() == null ? "" : "?" + base.getRawQuery()));
            boolean ignoreSsl = Boolean.parseBoolean(flag);
            HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15));
            if (ignoreSsl) {
                TrustManager[] trustAll = new TrustManager[]{new X509TrustManager() {
                    public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                    public void checkClientTrusted(X509Certificate[] chain, String authType) {}
                    public void checkServerTrusted(X509Certificate[] chain, String authType) {}
                }};
                SSLContext context = SSLContext.getInstance("TLS");
                context.init(null, trustAll, new SecureRandom());
                builder.sslContext(context);
            }
            HttpRequest request = HttpRequest.newBuilder(endpoint)
                    .timeout(Duration.ofSeconds(30))
                    .header("Accept", "application/vnd.kafka.v2+json, application/vnd.kafka+json, application/json")
                    .GET().build();
            System.out.println("WINDOWS JAVA: GET /topics; ignoreSsl=" + ignoreSsl);
            HttpResponse<String> response = builder.build().send(request, HttpResponse.BodyHandlers.ofString());
            System.out.println("WINDOWS JAVA: HTTP " + response.statusCode() + "; protocol=" + response.version());
            if (response.statusCode() != 200) System.exit(1);
            System.out.println("WINDOWS JAVA: HTTP 200 (body not printed or validated)");
        } catch (Exception e) {
            System.err.println("WINDOWS JAVA: " + e.getClass().getName());
            if (e instanceof IllegalArgumentException) System.err.println("WINDOWS JAVA: check literal URL and SSL in .env");
            for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
                System.err.println("  caused by: " + cause.getClass().getName());
            }
            System.exit(1);
        }
    }
}
