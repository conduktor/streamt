import dev.streamt.kstreams.Plan;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.Arrays;
import static java.nio.charset.StandardCharsets.UTF_8;

/** The trusted runner evaluates both plans. Never send a payload or SQL to stdout. */
class Compare {
    public static void main(String[] args) throws Exception {
        var input = new BufferedReader(new InputStreamReader(System.in, UTF_8));
        var before = new Plan(input.readLine().getBytes(UTF_8));
        var after = new Plan(input.readLine().getBytes(UTF_8));
        for (String line; (line = input.readLine()) != null; ) {
            byte[] record = line.getBytes(UTF_8);
            byte[] oldValue = before.transform(record);
            byte[] newValue = after.transform(record);
            if (oldValue == null) {
                System.out.println(newValue == null ? "excluded" : "added");
            } else if (newValue == null) {
                System.out.println("removed");
            } else {
                System.out.println(Arrays.equals(oldValue, newValue) ? "retained" : "changed");
            }
        }
    }
}
