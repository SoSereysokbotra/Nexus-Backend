package com.nexus.datalake.dataapi.error;

import java.net.URI;

import jakarta.servlet.http.HttpServletRequest;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.dao.DataAccessException;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * The contract's {@code Problem} (RFC 9457): adds {@code code} and {@code field} to the shared
 * handler's answers. Runs before {@code common}'s {@code ApiExceptionHandler}, which still
 * answers everything this one does not.
 */
@RestControllerAdvice
@Order(Ordered.HIGHEST_PRECEDENCE)
public class DataApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(DataApiExceptionHandler.class);

    @ExceptionHandler(DataApiException.class)
    ResponseEntity<ProblemDetail> handle(DataApiException exception, HttpServletRequest request) {
        if (exception instanceof UnavailableException) {
            log.warn("Answering 503 for {}: {}", request.getRequestURI(), String.valueOf(exception.getCause()));
        }
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(exception.getStatus(), exception.getMessage());
        problem.setType(URI.create(exception.getType()));
        problem.setTitle(exception.getTitle());
        problem.setInstance(URI.create(request.getRequestURI()));
        problem.setProperty("code", exception.getCode());
        if (exception.getField() != null) {
            problem.setProperty("field", exception.getField());
        }
        return ResponseEntity.status(exception.getStatus()).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(problem);
    }

    /** A number or a date that does not parse, e.g. {@code page=abc}: name the parameter. */
    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    ResponseEntity<ProblemDetail> handle(MethodArgumentTypeMismatchException exception, HttpServletRequest request) {
        return handle(new BadFilterException(exception.getName(), exception.getName() + " has the wrong type."), request);
    }

    /** A store failed outside the cache's fallback (the run history, for example). */
    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<ProblemDetail> handle(DataAccessException exception, HttpServletRequest request) {
        return handle(new UnavailableException("A data store", exception), request);
    }
}
