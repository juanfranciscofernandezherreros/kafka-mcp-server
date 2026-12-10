import java.io.BufferedReader;
import java.io.InputStreamReader;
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
    public static void main(String[] args) {
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(System.in));
            String url = in.readLine();
            String flag = in.readLine();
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
            for (Throwable cause = e.getCause(); cause != null; cause = cause.getCause()) {
                System.err.println("  caused by: " + cause.getClass().getName());
            }
            System.exit(1);
        }
    }
}
