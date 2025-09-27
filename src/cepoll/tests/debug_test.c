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
#include <sys/time.h>
#include <ctype.h>
#include <math.h>

// Configuration constants
#define NUM_CLIENTS 5   // Reduced for debugging
#define NUM_WORKERS 3   // Reduced for debugging  
#define TEST_DURATION 10  // 10 seconds for quick test
#define MESSAGES_PER_SECOND 5  // Reduced rate for debugging
#define PORT 8094

// Global variables to track processed and expected messages
static volatile int total_messages_processed = 0;
static volatile int total_messages_sent = 0;
static volatile int total_expected_messages = 0;
static volatile int shutdown_requested = 0;

// Track client-worker affinity
static int client_worker_assignment[NUM_CLIENTS];  // Track which worker handled each client's first message
static int client_messages_processed[NUM_CLIENTS]; // Count of messages processed per client
static int worker_messages_count[NUM_WORKERS];     // Count of messages processed by each worker
static pthread_mutex_t stats_mutex = PTHREAD_MUTEX_INITIALIZER;

// Global variables for pool and threads
static ce_pool_t *pool = NULL;
static pthread_t client_threads[NUM_CLIENTS];
static struct timeval start_time, end_time;

// Handler that tracks which worker processed the message
int debug_test_handler(ce_pool_t *pool_arg, int fd, void *data, size_t len, void *user_data) {
    (void)pool_arg;        // Mark unused parameter
    (void)user_data;   // Mark unused parameter

    if (len > 0) {
        pthread_mutex_lock(&stats_mutex);
        
        // Parse client ID from message content - messages are in format "ClientXX-..."
        int client_id = -1;
        char *msg = (char *)data;
        if (strncmp(msg, "Client", 6) == 0) {
            // Parse client ID from message: "ClientXX-..."
            char temp_msg[100];
            strncpy(temp_msg, msg, sizeof(temp_msg) - 1);
            temp_msg[sizeof(temp_msg) - 1] = '\0';
            
            // Find the digits after "Client"
            char *ptr = temp_msg + 6; // Skip "Client"
            while (*ptr && !isdigit(*ptr)) ptr++;
            
            if (*ptr) {
                client_id = atoi(ptr);
                // Validate client ID is within range
                if (client_id < 0 || client_id >= NUM_CLIENTS) {
                    client_id = -1; // Invalid client ID
                }
            }
        }
        
        if (client_id >= 0 && client_id < NUM_CLIENTS) {
            // Find the connection to get the assigned worker
            ce_connection_t *conn = NULL;
            for (size_t i = 0; i < pool->connections_count; i++) {
                if (pool->connections[i] && pool->connections[i]->fd == fd) {
                    conn = pool->connections[i];
                    break;
                }
            }
            
            if (conn) {
                int worker_index = conn->assigned_worker_index;
                
                // If this is the first message from this client, record the worker assignment
                if (client_worker_assignment[client_id] == -1) {
                    client_worker_assignment[client_id] = worker_index;
                    printf("Client %d assigned to worker %d\n", client_id, worker_index);
                } else if (client_worker_assignment[client_id] != worker_index) {
                    // This indicates a potential affinity violation
                    printf("WARNING: Client %d was reassigned from worker %d to worker %d\n", 
                           client_id, client_worker_assignment[client_id], worker_index);
                }
                
                // Update message counts
                total_messages_processed++;
                client_messages_processed[client_id]++;
                if (worker_index >= 0 && worker_index < NUM_WORKERS) {
                    worker_messages_count[worker_index]++;
                }
                
                // Debug: print each processed message
                printf("DEBUG: Processed message from Client %d on worker %d: %.*s\n", 
                       client_id, worker_index, (int)len, (char*)data);
            } else {
                printf("Could not find connection for fd=%d\n", fd);
            }
        } else {
            printf("Could not parse client ID from message: %s\n", msg);
        }
        
        pthread_mutex_unlock(&stats_mutex);
    }

    return 0;
}

// Client thread function that sends messages for the duration of the test
void* client_thread_func(void* arg) {
    int client_id = *(int*)arg;
    char buffer[1024];
    
    // Give time for server to start
    usleep(500000); // Wait for 500ms

    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        printf("Client %d: Failed to create socket\n", client_id);
        return NULL;
    }

    // Set socket options for performance
    int opt = 1;
    setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in address;
    address.sin_family = AF_INET;
    address.sin_port = htons(PORT);
    address.sin_addr.s_addr = inet_addr("127.0.0.1");

    if (connect(sock, (struct sockaddr *)&address, sizeof(address)) < 0) {
        printf("Client %d: Failed to connect to server: %s\n", client_id, strerror(errno));
        close(sock);
        return NULL;
    }

    printf("Client %d connected\n", client_id);

    // Send messages for TEST_DURATION seconds
    time_t client_start_time = time(NULL);
    time_t current_time = client_start_time;
    int message_counter = 0;
    int last_reported_time = 0;

    while ((current_time - client_start_time) < TEST_DURATION && !shutdown_requested) {
        snprintf(buffer, sizeof(buffer), "Client%d-Message%d-TS%ld\n", 
                 client_id, message_counter++, (long)current_time);

        ssize_t sent = send(sock, buffer, strlen(buffer), 0);
        if (sent < 0) {
            printf("Client %d: Failed to send message %d: %s\n", client_id, message_counter-1, strerror(errno));
            break;
        } else {
            pthread_mutex_lock(&stats_mutex);
            total_messages_sent++;
            total_expected_messages++;
            pthread_mutex_unlock(&stats_mutex);
        }

        // Periodically report progress every 2 seconds
        current_time = time(NULL);
        if (current_time - last_reported_time >= 2) {
            printf("Client %d: Sent %d messages so far\n", client_id, message_counter);
            last_reported_time = (int)current_time;
        }

        // Sleep to control message rate
        usleep(1000000 / MESSAGES_PER_SECOND); // Microseconds between messages
    }

    printf("Client %d finished after sending %d messages\n", client_id, message_counter);
    
    close(sock);
    return NULL;
}

// Timer thread to stop the server after the test duration
void* timer_thread_func(void* arg) {
    (void)arg;  // Mark unused parameter
    printf("Timer thread started, will stop test after %d seconds...\n", TEST_DURATION);
    
    // Provide periodic updates every 2 seconds
    for (int elapsed = 0; elapsed < TEST_DURATION; elapsed += 2) {
        sleep(2);
        pthread_mutex_lock(&stats_mutex);
        int current_processed = total_messages_processed;
        int current_sent = total_messages_sent;
        pthread_mutex_unlock(&stats_mutex);
        
        printf("Time elapsed: %d seconds - Messages sent: %d, processed: %d\n", 
               elapsed + 2, current_sent, current_processed);
    }
    
    // Signal shutdown to stop client threads from sending more messages
    printf("Test duration reached, signaling shutdown...\n");
    pthread_mutex_lock(&stats_mutex);
    shutdown_requested = 1;
    pthread_mutex_unlock(&stats_mutex);
    
    // Give a little time for in-flight messages to reach the server
    sleep(1);
    
    // Wait for all sent messages to be processed before stopping the server
    printf("Waiting for all messages to be processed before stopping server...\n");
    int wait_cycles = 0;
    const int max_wait_cycles = 30; // Maximum wait cycles (30 * 0.2s = 6s)
    int last_processed = 0;
    int same_count_cycles = 0;
    const int max_same_count_cycles = 10; // If count doesn't change for 10 cycles (2s), assume done
    
    while (wait_cycles < max_wait_cycles && same_count_cycles < max_same_count_cycles) {
        pthread_mutex_lock(&stats_mutex);
        int sent = total_messages_sent;
        int processed = total_messages_processed;
        pthread_mutex_unlock(&stats_mutex);
        
        // Check if all sent messages have been processed
        if (processed >= sent && sent > 0) {
            printf("All %d messages processed, stopping the server...\n", processed);
            break;
        }
        
        // Check if no new messages have been processed recently
        if (processed == last_processed && processed > 0) {
            same_count_cycles++;
        } else {
            same_count_cycles = 0; // New messages processed, reset counter
        }
        
        last_processed = processed;
        
        if (wait_cycles % 5 == 0) { // Print every 5 cycles (every second with 0.2s sleep)
            printf("Waiting: %d sent, %d processed (same count cycles: %d/%d)...\n", 
                   sent, processed, same_count_cycles, max_same_count_cycles);
        }
        
        usleep(200000); // Sleep for 0.2 seconds
        wait_cycles++;
    }
    
    printf("Stopping the server...\n");
    if (pool) {
        ce_pool_stop(pool);
    }
    
    return NULL;
}

int main(void) {
    printf("Starting Debug Stress Test...\n");
    printf("Configuration:\n");
    printf("- Number of clients: %d\n", NUM_CLIENTS);
    printf("- Number of worker threads: %d\n", NUM_WORKERS);
    printf("- Test duration: %d seconds\n", TEST_DURATION);
    printf("- Messages per second per client: %d\n", MESSAGES_PER_SECOND);
    printf("- Expected total messages: ~%d\n", NUM_CLIENTS * MESSAGES_PER_SECOND * TEST_DURATION);
    printf("\n");

    // Initialize client-worker assignment tracking arrays
    for (int i = 0; i < NUM_CLIENTS; i++) {
        client_worker_assignment[i] = -1;  // Unassigned initially
        client_messages_processed[i] = 0;
    }
    
    for (int i = 0; i < NUM_WORKERS; i++) {
        worker_messages_count[i] = 0;
    }

    pool = ce_pool_create(NUM_CLIENTS * 2);  // Support more connections than clients
    if (!pool) {
        printf("Failed to create event pool\n");
        return 1;
    }

    // Set up server on port 8094 with the debug test handler
    if (ce_pool_add_server(pool, PORT, debug_test_handler, NULL) < 0) {
        printf("Failed to add server\n");
        int ret = ce_pool_destroy(pool);
        if (ret != 0) {
            printf("ce_pool_destroy failed with code %d\n", ret);
        }
        return 1;
    }

    printf("Server started on port %d with %d worker threads\n", PORT, NUM_WORKERS);

    // Add worker threads
    if (ce_pool_add_worker_threads(pool, NUM_WORKERS) < 0) {
        printf("Failed to add worker threads\n");
        int ret = ce_pool_destroy(pool);
        if (ret != 0) {
            printf("ce_pool_destroy failed with code %d\n", ret);
        }
        return 1;
    }

    // Create client threads
    int client_ids[NUM_CLIENTS];
    for (int i = 0; i < NUM_CLIENTS; i++) {
        client_ids[i] = i;
    }

    printf("Creating %d client threads...\n", NUM_CLIENTS);

    // Start all client threads
    for (int i = 0; i < NUM_CLIENTS; i++) {
        if (pthread_create(&client_threads[i], NULL, client_thread_func, &client_ids[i]) != 0) {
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

    printf("All client threads created, starting timer thread...\n");

    // Start a timer thread to stop the test after the specified duration
    pthread_t timer_thread;
    if (pthread_create(&timer_thread, NULL, timer_thread_func, NULL) != 0) {
        printf("Failed to create timer thread\n");
        // Cleanup
        for (int i = 0; i < NUM_CLIENTS; i++) {
            pthread_join(client_threads[i], NULL);
        }
        int ret = ce_pool_destroy(pool);
        if (ret != 0) {
            printf("ce_pool_destroy failed with code %d\n", ret);
        }
        return 1;
    }

    // Record start time
    gettimeofday(&start_time, NULL);
    printf("Starting event loop...\n");

    // Start the main event loop (this is blocking)
    ce_pool_run_server(pool);

    printf("Event loop finished, joining timer thread...\n");

    // Join timer thread
    void *timer_result;
    pthread_join(timer_thread, &timer_result);

    printf("Joining client threads...\n");
    
    // Join all client threads
    for (int i = 0; i < NUM_CLIENTS; i++) {
        pthread_join(client_threads[i], NULL);
    }

    // Record end time
    gettimeofday(&end_time, NULL);

    // Destroy the pool
    int ret = ce_pool_destroy(pool);
    if (ret != 0) {
        printf("ce_pool_destroy failed with code %d\n", ret);
    }

    // Calculate test duration
    double test_duration = (double)(end_time.tv_sec - start_time.tv_sec) +
                          (double)(end_time.tv_usec - start_time.tv_usec) / 1000000.0;

    // Print results
    printf("\n--- Debug Stress Test Results ---\n");
    printf("Test Duration: %.2f seconds\n", test_duration);
    printf("Messages Sent: %d\n", total_messages_sent);
    printf("Messages Expected: %d\n", total_expected_messages);
    printf("Messages Processed: %d\n", total_messages_processed);
    printf("Message Delivery Rate: %.2f%%\n", 
           total_expected_messages > 0 ? (double)total_messages_processed * 100.0 / total_expected_messages : 0.0);

    // Check worker affinity (each client should be processed by only one worker)
    printf("\nClient-Worker Assignment:\n");
    for (int i = 0; i < NUM_CLIENTS; i++) {
        if (client_worker_assignment[i] != -1 && client_messages_processed[i] > 0) {
            printf("Client %d: assigned to worker %d, processed %d messages\n", 
                   i, client_worker_assignment[i], client_messages_processed[i]);
        } else if (client_messages_processed[i] > 0) {
            printf("Client %d: no worker assignment recorded but processed %d messages\n", 
                   i, client_messages_processed[i]);
        } else {
            printf("Client %d: no messages processed\n", i);
        }
    }

    printf("\nWorker Load Distribution:\n");
    for (int i = 0; i < NUM_WORKERS; i++) {
        printf("Worker %d: processed %d messages\n", i, worker_messages_count[i]);
    }

    // Check if all workers processed messages
    int workers_with_messages = 0;
    for (int i = 0; i < NUM_WORKERS; i++) {
        if (worker_messages_count[i] > 0) {
            workers_with_messages++;
        }
    }
    printf("\nWorkers with messages processed: %d/%d\n", workers_with_messages, NUM_WORKERS);
    
    // Final assessment
    printf("\n--- Test Assessment ---\n");
    int all_messages_delivered = (total_messages_processed == total_expected_messages);
    printf("All messages delivered: %s\n", all_messages_delivered ? "YES" : "NO");
    printf("All workers active: %s\n", workers_with_messages == NUM_WORKERS ? "YES" : "NO");
    
    if (all_messages_delivered && workers_with_messages == NUM_WORKERS) {
        printf("\nOVERALL RESULT: PASSED - All requirements met!\n");
        return 0;
    } else {
        printf("\nOVERALL RESULT: FAILED - Some requirements not met!\n");
        return 1;
    }
}
