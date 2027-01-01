package io.github.abhinav343.accounts;

import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/** Says what went wrong in the same form as the relay: {"error": "..."}. */
@RestControllerAdvice
class Problems {
    /** Something the caller should know. */
    static final class Problem extends RuntimeException {
        final HttpStatus status;

        Problem(HttpStatus status, String say) {
            super(say, null, false, false);
            this.status = status;
        }
    }

    @ExceptionHandler
    ResponseEntity<Map<String, String>> problem(Problem p) {
        return ResponseEntity.status(p.status).body(Map.of("error", p.getMessage()));
    }

    /** For the filters, which run before any controller. The text must not need escaping. */
    static void write(HttpServletResponse answer, int status, String say) throws IOException {
        answer.setStatus(status);
        answer.setContentType("application/json");
        answer.getWriter().write("{\"error\":\"" + say + "\"}");
    }
}
