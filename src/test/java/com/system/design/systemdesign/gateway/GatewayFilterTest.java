package com.system.design.systemdesign.gateway;

import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.mockito.Mockito.*;

/**
 * Tests for the API Gateway filter.
 * Verifies: client auth enforcement, admin bypass, and pass-through for valid requests.
 */
class GatewayFilterTest {

    private GatewayFilter filter;
    private HttpServletRequest request;
    private HttpServletResponse response;
    private FilterChain chain;

    @BeforeEach
    void setUp() {
        filter = new GatewayFilter();
        request = mock(HttpServletRequest.class);
        response = mock(HttpServletResponse.class);
        chain = mock(FilterChain.class);
    }

    @Test
    void passes_request_with_client_id_header() throws Exception {
        when(request.getRequestURI()).thenReturn("/api/transfers");
        when(request.getMethod()).thenReturn("POST");
        when(request.getHeader("X-Client-ID")).thenReturn("mobile-app-v1");

        filter.doFilterInternal(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(response, never()).sendError(anyInt(), anyString());
    }

    @Test
    void rejects_request_without_client_id() throws Exception {
        when(request.getRequestURI()).thenReturn("/api/transfers");
        when(request.getMethod()).thenReturn("POST");
        when(request.getHeader("X-Client-ID")).thenReturn(null);

        filter.doFilterInternal(request, response, chain);

        verify(response).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
        verify(chain, never()).doFilter(any(), any());
    }

    @Test
    void rejects_request_with_blank_client_id() throws Exception {
        when(request.getRequestURI()).thenReturn("/api/transfers");
        when(request.getMethod()).thenReturn("POST");
        when(request.getHeader("X-Client-ID")).thenReturn("   ");

        filter.doFilterInternal(request, response, chain);

        verify(response).sendError(eq(HttpServletResponse.SC_BAD_REQUEST), anyString());
        verify(chain, never()).doFilter(any(), any());
    }

    @Test
    void admin_requests_bypass_client_id_check() throws Exception {
        when(request.getRequestURI()).thenReturn("/admin/toggle-fraud-failure");
        when(request.getMethod()).thenReturn("POST");
        when(request.getHeader("X-Client-ID")).thenReturn(null);

        filter.doFilterInternal(request, response, chain);

        // Filter should pass through WITHOUT requiring X-Client-ID
        verify(chain).doFilter(request, response);
        verify(response, never()).sendError(anyInt(), anyString());
    }
}
