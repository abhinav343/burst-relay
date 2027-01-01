package io.github.abhinav343.accounts;

import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/** Says what went wrong in the same form as the relay: {"error": "..."}. */
@RestControllerAdvice
class Problems {
    private static final Logger log = LoggerFactory.getLogger(Problems.class);

    /** Something the caller should know. */
    static final class Problem extends RuntimeException {
        final HttpStatus status;

        Problem(HttpStatus status, String say) {
            super(say, null, false, false);
            this.status = status;
        }

        static Problem signInFirst() {
            return new Problem(HttpStatus.UNAUTHORIZED, "sign in first");
        }
    }

    @ExceptionHandler
    ResponseEntity<Map<String, String>> problem(Problem p) {
        return ResponseEntity.status(p.status).body(Map.of("error", p.getMessage()));
    }

    @ExceptionHandler({HttpMessageNotReadableException.class, HttpMediaTypeNotSupportedException.class})
    ResponseEntity<Map<String, String>> unreadable() {
        return problem(new Problem(HttpStatus.BAD_REQUEST, "the request is not understood"));
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ResponseEntity<Map<String, String>> noSuchId() {
        return problem(new Problem(HttpStatus.NOT_FOUND, "not found"));
    }

    @ExceptionHandler({DataAccessException.class, CannotCreateTransactionException.class})
    ResponseEntity<Map<String, String>> noDatabase(Exception e) {
        log.error("the database", e);
        return problem(new Problem(HttpStatus.SERVICE_UNAVAILABLE, "accounts cannot reach its database right now"));
    }

    /** For the filters, which run before any controller. The text must not need escaping. */
    static void write(HttpServletResponse answer, int status, String say) throws IOException {
        answer.setStatus(status);
        answer.setContentType("application/json");
        answer.getWriter().write("{\"error\":\"" + say + "\"}");
    }
}
