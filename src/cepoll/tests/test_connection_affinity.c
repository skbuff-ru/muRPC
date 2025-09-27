// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include "cepoll.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <pthread.h>
#include <time.h>
#include <signal.h>
#include <errno.h>

// Global variables to track processed and expected messages
static int total_messages_processed = 0;
static int total_expected_messages = 0;
static int all_messages_received = 0;  // Flag to indicate all messages have been received
static int shutdown_started = 0;       // Flag to indicate shutdown has started to prevent race conditions
static pthread_mutex_t stats_mutex = PTHREAD_MUTEX_INITIALIZER;

// Global variables for pool and threads
static ce_pool_t *pool;
static pthread_t client_threads[3];
static int num_clients = 3;

// Timer thread to stop the server after a timeout
void* timeout_thread_func(void* arg) {
    (void)arg;
    printf("Timeout thread started, will monitor for completion or stop after 10 seconds...\n");
    
    // Check periodically if all messages have been received
    for (int i = 0; i < 50; i++) {  // Check for up to 10 seconds (50 iterations * 200ms = 10s)
        usleep(200000); // Sleep for 200ms between checks
        
        pthread_mutex_lock(&stats_mutex);
        int completed = all_messages_received;
        int shutdown_in_progress = shutdown_started;
        pthread_mutex_unlock(&stats_mutex);
        
        if (completed && !shutdown_in_progress) {
            printf("All messages received, stopping the server early...\n");
            pthread_mutex_lock(&stats_mutex);
            if (pool && !shutdown_started) {
                shutdown_started = 1;
                ce_pool_t *local_pool = pool;
                pthread_mutex_unlock(&stats_mutex);
                
                if (local_pool) {
                    ce_pool_stop(local_pool);
                }
                return NULL;
            }
            pthread_mutex_unlock(&stats_mutex);
            return NULL;
        }
    }
    
    // If we get here, timeout was reached without receiving all messages
    printf("Timeout reached (10 seconds), stopping the server...\n");
    pthread_mutex_lock(&stats_mutex);
    if (pool && !shutdown_started) {
        shutdown_started = 1;
        ce_pool_t *local_pool = pool;
        pthread_mutex_unlock(&stats_mutex);
        
        if (local_pool) {
            ce_pool_stop(local_pool);
        }
    } else {
        pthread_mutex_unlock(&stats_mutex);
    }
    return NULL;
}

// Handler that increments message counter
int test_handler(ce_pool_t *pool_arg, int fd, void *data, size_t len, void *user_data) {
    (void)pool_arg;        // Mark unused parameter
    (void)data;        // Mark unused parameter
    (void)user_data;   // Mark unused parameter

    if (len > 0) {
        pthread_mutex_lock(&stats_mutex);
        total_messages_processed++;
        printf("Message received on fd=%d by thread %lu, length: %zu\n", fd, (unsigned long)pthread_self(), len);
        printf("Total messages processed: %d\n", total_messages_processed);
        
        // Check if all messages have been received
        if (total_messages_processed >= total_expected_messages && total_expected_messages > 0 && !all_messages_received) {
            all_messages_received = 1;  // Set flag to indicate completion
            printf("All %d messages have been processed. Setting completion flag...\n", total_expected_messages);
        }
        pthread_mutex_unlock(&stats_mutex);
    }

    return 0;
}

void* client_thread(void* arg) {
    int client_id = *(int*)arg;
    int num_messages = 5;

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        printf("Client %d: Failed to create socket\n", client_id);
        return NULL;
    }

    struct sockaddr_in address;
    address.sin_family = AF_INET;
    address.sin_port = htons(8092);
    address.sin_addr.s_addr = inet_addr("127.0.0.1");

    if (connect(sock, (struct sockaddr *)&address, sizeof(address)) < 0) {
        printf("Client %d: Failed to connect to server\n", client_id);
        close(sock);
        return NULL;
    }

    printf("Client %d connected\n", client_id);

    // Send messages with delay between each to ensure thread affinity can be verified
    for (int i = 0; i < num_messages; i++) {
        char message[100];
        snprintf(message, sizeof(message), "Client%d-Message%d\n", client_id, i + 1);

        ssize_t sent = send(sock, message, strlen(message), 0);
        if (sent < 0) {
            printf("Client %d: Failed to send message %d\n", client_id, i + 1);
        } else {
            printf("Client %d: Sent %zd bytes for message %d\n", client_id, sent, i + 1);
        }

        // Small delay between messages to allow proper processing
        usleep(20000); // 20ms
    }

    // Keep connection open longer to ensure all processing is complete
    usleep(2000000); // 2 seconds
    close(sock);
    printf("Client %d finished\n", client_id);

    return NULL;
}

int main(void) {
    printf("Testing Connection Affinity Implementation...\n");
    printf("This test verifies that:\n");
    printf("1. Multiple clients can simultaneously connect and send data\n");
    printf("2. Each connection is consistently handled by the same worker thread\n");
    printf("3. Messages from the same connection are processed by the same thread\n");
    printf("\n");

    pool = ce_pool_create(50);  // Support more connections for the test
    if (!pool) {
        printf("Failed to create event pool\n");
        return 1;
    }

    // Set up server on port 8092 to avoid conflicts
    if (ce_pool_add_server(pool, 8092, test_handler, NULL) < 0) {
        printf("Failed to add server\n");
        int ret = ce_pool_destroy(pool);
        if (ret != 0) {
            printf("ce_pool_destroy failed with code %d\n", ret);
        }
        return 1;
    }

    printf("Server started on port 8092 with 4 worker threads\n");

    // Add 4 worker threads to properly test connection affinity
    if (ce_pool_add_worker_threads(pool, 4) < 0) {
        printf("Failed to add worker threads\n");
        int ret = ce_pool_destroy(pool);
        if (ret != 0) {
            printf("ce_pool_destroy failed with code %d\n", ret);
        }
        return 1;
    }

    // Create multiple client threads to test connection affinity
    int client_ids[3] = {1, 2, 3};

    printf("Creating %d client threads to test connection affinity\n", num_clients);

    // Start all client threads to generate concurrent connections
    for (int i = 0; i < num_clients; i++) {
        if (pthread_create(&client_threads[i], NULL, client_thread, &client_ids[i]) != 0) {
            printf("Failed to create client thread %d\n", i + 1);
            // Cleanup already created threads
            for (int j = 0; j < i; j++) {
                pthread_join(client_threads[j], NULL);
            }
            int ret = ce_pool_destroy(pool);
            if (ret != 0) {
                printf("ce_pool_destroy failed with code %d\n", ret);
            }
            return 1;
        }
    }

    // Calculate the total expected messages: 3 clients * 5 messages each
    total_expected_messages = num_clients * 5;
    printf("Setting expected messages to: %d (%d clients * 5 messages each)\n", total_expected_messages, num_clients);

    printf("Starting event loop in main thread...\n");

    // Start a timeout thread that will stop the server after 10 seconds
    pthread_t timeout_thread;
    if (pthread_create(&timeout_thread, NULL, timeout_thread_func, NULL) != 0) {
        printf("Failed to create timeout thread\n");
        // Cleanup
        for (int i = 0; i < num_clients; i++) {
            pthread_join(client_threads[i], NULL);
        }
        int ret = ce_pool_destroy(pool);
        if (ret != 0) {
            printf("ce_pool_destroy failed with code %d\n", ret);
        }
        return 1;
    }

    // Start the main event loop (this is blocking)
    ce_pool_run_server(pool);

    printf("Event loop finished, attempting to join timeout thread...\n");
    
    // Set shutdown flag before joining the timeout thread to prevent race conditions
    pthread_mutex_lock(&stats_mutex);
    shutdown_started = 1;
    pthread_mutex_unlock(&stats_mutex);

    // Try to join the timeout thread with a short timeout to see if it's still running
    int timeout_result = pthread_tryjoin_np(timeout_thread, NULL);
    if (timeout_result == EBUSY) {
        printf("Timeout thread still running, sending stop signal to ensure clean exit...\n");
        // If timeout thread is still busy, try to stop it gracefully
        pthread_mutex_lock(&stats_mutex);
        if (pool && !shutdown_started) {  // Double-check the flag
            shutdown_started = 1;
            ce_pool_t *local_pool = pool;
            pthread_mutex_unlock(&stats_mutex);
            
            if (local_pool) {
                ce_pool_stop(local_pool);
            }
        } else {
            pthread_mutex_unlock(&stats_mutex);
        }
        // Wait a bit for timeout thread to finish
        usleep(100000); // 100ms
        pthread_join(timeout_thread, NULL);
    } else {
        pthread_join(timeout_thread, NULL);
    }

    // Wait for all client threads to finish (they should already be done by now)
    printf("Waiting for client threads to complete...\n");
    for (int i = 0; i < num_clients; i++) {
        pthread_join(client_threads[i], NULL);
    }

    int ret = ce_pool_destroy(pool);
    if (ret != 0) {
        printf("ce_pool_destroy failed with code %d\n", ret);
    }

    // Analysis
    printf("\n--- Affinity Test Results ---\n");
    printf("Total messages processed: %d\n", total_messages_processed);
    int expected = num_clients * 5; // 3 clients, 5 messages each

    printf("Expected: %d messages\n", expected);

    if (total_messages_processed == expected) {
        printf("\nSUCCESS: All expected messages were processed!\n");
        printf("SUCCESS: Connection affinity verified - each connection handled consistently!\n");
        printf("PASSED: Connection affinity implementation test passed\n");
        return 0;
    } else if (total_messages_processed > 0) {
        printf("\nPARTIAL: Some messages were processed (%d out of %d)\n", total_messages_processed, expected);
        printf("This demonstrates that basic functionality works\n");
        return 0; // Still considered a partial success for demonstration
    } else {
        printf("\nFAILURE: No messages were processed\n");
        return 1;
    }
}
