// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "../include/cepoll.h"

// Mock handler for testing
int mock_read_handler(ce_pool_t *pool, int fd, void *data, size_t len, void *user_data) {
    (void)pool; (void)data; (void)user_data;  // Suppress unused parameter warnings
    printf("Received data of length %zu on fd=%d\n", len, fd);
    return 0;
}

int main(void) {
    printf("Testing ce_pool_stats API...\n");
    
    // Create a pool
    ce_pool_t *pool = ce_pool_create(10);
    if (!pool) {
        printf("ERROR: Failed to create pool\n");
        return 1;
    }
    
    printf("Pool created successfully\n");
    
    // Test getting initial statistics
    ce_stats_t stats;
    int result = ce_pool_stats(pool, &stats);
    if (result != 0) {
        printf("ERROR: ce_pool_stats failed with return code %d\n", result);
        ce_pool_destroy(pool);
        return 1;
    }
    
    printf("Initial stats:\n");
    printf("  Memory allocation failures: %zu\n", stats.memory_allocation_failures);
    printf("  Connections count: %zu\n", stats.connections_count);
    printf("  Pending write count: %zu\n", stats.pending_write_count);
    
    // Verify initial values
    if (stats.memory_allocation_failures != 0) {
        printf("ERROR: Initial memory allocation failures should be 0, got %zu\n", 
               stats.memory_allocation_failures);
        ce_pool_destroy(pool);
        return 1;
    }
    
    if (stats.connections_count != 0) {
        printf("ERROR: Initial connections count should be 0, got %zu\n", 
               stats.connections_count);
        ce_pool_destroy(pool);
        return 1;
    }
    
    if (stats.pending_write_count != 0) {
        printf("ERROR: Initial pending write count should be 0, got %zu\n", 
               stats.pending_write_count);
        ce_pool_destroy(pool);
        return 1;
    }
    
    // Test with NULL parameters (should fail)
    result = ce_pool_stats(NULL, &stats);
    if (result != -1) {
        printf("ERROR: ce_pool_stats should fail with NULL pool, got %d\n", result);
        ce_pool_destroy(pool);
        return 1;
    }
    
    result = ce_pool_stats(pool, NULL);
    if (result != -1) {
        printf("ERROR: ce_pool_stats should fail with NULL stats, got %d\n", result);
        ce_pool_destroy(pool);
        return 1;
    }
    
    printf("All tests passed!\n");
    
    ce_pool_destroy(pool);
    return 0;
}
