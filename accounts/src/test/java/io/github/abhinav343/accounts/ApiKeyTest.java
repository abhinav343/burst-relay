package io.github.abhinav343.accounts;

import static org.assertj.core.api.Assertions.assertThat;

import com.jayway.jsonpath.JsonPath;
import com.nimbusds.jwt.SignedJWT;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

@ExtendWith(OutputCaptureExtension.class)
class ApiKeyTest extends ServerTest {
    private static String read(String body, String path) {
        return JsonPath.read(body, path);
    }

    private static String person(String body) throws Exception {
        assertThat(JsonPath.<Integer>read(body, "$.expires_in")).isEqualTo(600);
        return SignedJWT.parse(read(body, "$.token")).getJWTClaimsSet().getSubject();
    }

    private int exchange(String key) {
        return browser().send("POST", "/account/keys/token", null, "Authorization", "Bearer " + key).statusCode();
    }

    @Test
    void aKeyWorksUntilItIsDeletedAndIsNotKept(CapturedOutput log) throws Exception {
        var ann = browser().signIn(GITHUB, 201, "ann");
        var made = ann.send("POST", "/account/keys", "{\"name\":\" dome computer \"}");
        assertThat(made.statusCode()).isEqualTo(201);
        var key = read(made.body(), "$.key");
        assertThat(key).matches("brk_[A-Za-z0-9_-]{43}");
        assertThat(read(made.body(), "$.name")).isEqualTo("dome computer");

        var script = browser(); // no cookie, and no proof that it comes from the page
        var got = script.send("POST", "/account/keys/token", null, "Authorization", "Bearer " + key);
        assertThat(got.statusCode()).isEqualTo(200);
        assertThat(person(got.body())).isEqualTo(person(ann.send("POST", "/account/token", null).body()));
        assertThat(script.cookies).isEmpty();

        var me = ann.get("/account/me").body();
        assertThat(me).doesNotContain(key);
        assertThat(read(me, "$.keys[0].starts")).isEqualTo(key.substring(0, 8));
        assertThat(read(me, "$.keys[0].last_used_at")).isNotNull();
        assertThat(db.sql("SELECT k::text FROM api_keys k").query(String.class).list()).noneMatch(row -> row.contains(key.substring(8)));

        var ben = browser().signIn(GITHUB, 202, "ben");
        var path = "/account/keys/" + read(made.body(), "$.id");
        assertThat(ben.send("DELETE", path, null).statusCode()).isEqualTo(404);
        assertThat(exchange(key)).isEqualTo(200);
        assertThat(ann.send("DELETE", path, null).statusCode()).isEqualTo(204);
        // backup.sh reads this list, so that a deleted key stays deleted when an older backup comes back.
        assertThat(db.sql("SELECT count(*) FROM removed_keys WHERE ? LIKE '%' || id").param(path).query(Long.class).single()).isEqualTo(1);
        assertThat(exchange(key)).isEqualTo(401);
        assertThat(log).doesNotContain("brk_").doesNotContain("eyJ");
    }

    @Test
    void wrongKeysAllGetTheSameAnswer() {
        var answers = List.of("brk_" + "a".repeat(43), "", "x", "brk_").stream()
                .map(k -> browser().send("POST", "/account/keys/token", null, "Authorization", "Bearer " + k)).map(r -> r.statusCode() + r.body()).distinct().toList();
        assertThat(answers).hasSize(1).allMatch(a -> a.startsWith("401"));
        assertThat(browser().send("POST", "/account/keys/token", null).statusCode()).isEqualTo(401);
        assertThat(browser().send("POST", "/account/token", null).statusCode()).isIn(401, 403);
    }

    @Test
    void fiveKeysAlsoWhenAskedAtOnce() throws Exception {
        var ann = browser().signIn(GITHUB, 203, "ann");
        List<Integer> answers;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Callable<Integer> one = () -> ann.send("POST", "/account/keys", "{\"name\":\"k\"}").statusCode();
            answers = pool.invokeAll(List.of(one, one, one, one, one, one, one, one)).stream().map(f -> f.resultNow()).sorted().toList();
        }
        assertThat(answers).containsExactly(201, 201, 201, 201, 201, 409, 409, 409);
    }

    @Test
    void aKeyNeedsAName() {
        var ann = browser().signIn(GITHUB, 204, "ann");
        for (var body : List.of("{\"name\":\"  \"}", "{\"name\":\"" + "a".repeat(101) + "\"}", "{\"name\":\"a\\u0000b\"}", "{}", "{", "[]")) {
            var r = ann.send("POST", "/account/keys", body);
            assertThat(r.statusCode()).as(body).isEqualTo(400);
            assertThat(r.body()).as(body).contains("\"error\"");
        }
        assertThat(ann.send("DELETE", "/account/keys/x", null).statusCode()).isEqualTo(404);
    }
}
