package com.shopflow.order.api;

import com.shopflow.order.application.OrderService;
import com.shopflow.order.domain.DomainException;
import com.shopflow.order.domain.InvalidTransitionException;
import com.shopflow.order.domain.NotFoundException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
class ApiExceptionHandler {

  @ExceptionHandler(NotFoundException.class)
  ProblemDetail notFound(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
  }

  @ExceptionHandler(DomainException.class)
  ProblemDetail domain(RuntimeException e) {
    return ProblemDetail.forStatusAndDetail(HttpStatus.UNPROCESSABLE_ENTITY, e.getMessage());
  }

  @ExceptionHandler({
    InvalidTransitionException.class,
    OrderService.OutOfStockException.class,
    DataIntegrityViolationException.class // Idempotency-Key concorrente ou de outro cliente
  })
  ProblemDetail conflict(RuntimeException e) {
    String detail =
        e instanceof DataIntegrityViolationException ? "Idempotency-Key já usada" : e.getMessage();
    return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, detail);
  }
}
