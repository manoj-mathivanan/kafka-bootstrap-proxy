package com.kafka.bootstrap.controller;

import jakarta.servlet.http.HttpServletRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.io.BufferedReader;
import java.io.IOException;
import java.util.Enumeration;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Collectors;

@Slf4j
@RestController
@RequestMapping("/**")
public class RequestMonitorController {

    @RequestMapping(method = {RequestMethod.GET, RequestMethod.POST, RequestMethod.PUT, 
                              RequestMethod.DELETE, RequestMethod.PATCH, RequestMethod.OPTIONS, 
                              RequestMethod.HEAD})
    public ResponseEntity<String> handleAllRequests(
            HttpServletRequest request,
            @RequestBody(required = false) String body) {
        
        try {
            // Log the URL
            String url = request.getRequestURL().toString();
            String queryString = request.getQueryString();
            if (queryString != null) {
                url += "?" + queryString;
            }
            
            // Log the HTTP method
            String method = request.getMethod();
            
            // Log headers
            Map<String, String> headers = new HashMap<>();
            Enumeration<String> headerNames = request.getHeaderNames();
            while (headerNames.hasMoreElements()) {
                String headerName = headerNames.nextElement();
                headers.put(headerName, request.getHeader(headerName));
            }
            
            // Print all details
            log.info("==================== INCOMING REQUEST ====================");
            log.info("URL: {}", url);
            log.info("HTTP Method: {}", method);
            log.info("Headers: {}", headers);
            log.info("Payload: {}", body != null ? body : "(empty)");
            log.info("==========================================================");
            
            return ResponseEntity.ok("Request received and logged");
            
        } catch (Exception e) {
            log.error("Error processing request", e);
            return ResponseEntity.internalServerError().body("Error: " + e.getMessage());
        }
    }
}
