// src/cepoll/include/cepoll.h
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#ifndef NEW_CEPOOL_H
#define NEW_CEPOOL_H

#ifdef __cplusplus
extern "C" {
#endif

#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <sched.h>
#include <pthread.h>

// For atomic operations, we use compiler intrinsics that work in both C and C++
#define CE_ATOMIC volatile
#define ce_atomic_init(obj, val) do { *(obj) = (val); } while(0)
#ifdef __GNUC__
    #define ce_atomic_fetch_add(obj, inc) __sync_fetch_and_add(obj, inc)
    #define ce_atomic_load(obj) (*(obj))
#else
    // Fallback implementation - this is not truly atomic but works for basic cases
    #define ce_atomic_fetch_add(obj, inc) (*(obj) += (inc))
    #define ce_atomic_load(obj) (*(obj))
#endif

#include "cepoll_settings.h"

// Debug print macro - conditionally compiled
#ifdef CEPOLL_DEBUG
#define CEPOLL_DEBUG_PRINT(fmt, ...) printf("cepoll: %s:%d: " fmt "\n", __func__, __LINE__, ##__VA_ARGS__)
#else
#define CEPOLL_DEBUG_PRINT(...) ((void)0)
#endif

// Forward declarations
typedef struct ce_pool_s ce_pool_t;

// Callback function types
typedef int (*ce_read_handler_pt)(ce_pool_t *pool, int fd, void *data, size_t len, void *user_data);
typedef void (*ce_close_handler_pt)(ce_pool_t *pool, int fd, void *user_data);

// Statistics structure
typedef struct ce_stats_s {
    size_t memory_allocation_failures;  // Number of memory allocation failures
    size_t pending_write_count;         // Current number of pending writes
    size_t connections_count;           // Current number of connections
    // More statistics can be added in the future
} ce_stats_t;

// Connection structure
// Structure to hold pending write data
typedef struct ce_pending_write_s {
    char *data;
    size_t len;
    size_t sent;
    struct ce_pending_write_s *next;
} ce_pending_write_t;

// Memory pool for pending write structures
typedef struct ce_pending_write_pool_s {
    ce_pending_write_t *pool;           // Pool of pre-allocated structures
    size_t pool_size;                   // Total number of structures in pool
    size_t pool_capacity;               // Maximum number of structures
    size_t *free_indices;               // Array of free indices in the pool
    size_t free_count;                  // Number of free structures in the pool
} ce_pending_write_pool_t;

typedef struct ce_connection_s {
    int fd;
    void *buffer;
    size_t buffer_size;
    size_t buffer_len;
    size_t delimiter_find_start_pos;
    ce_read_handler_pt handler;
    ce_close_handler_pt close_handler;
    void *user_data;
    struct sockaddr_in addr;
    int assigned_worker_index;  // Index of the worker thread assigned to this connection
    pthread_mutex_t buffer_mutex;  // Mutex to protect buffer access for this connection

    pthread_mutex_t write_mutex;  // Mutex to protect all write queue and ops
    ce_pending_write_t *pending_writes_head;  // Head of pending write queue
    ce_pending_write_t *pending_writes_tail;  // Tail of pending write queue
    ce_pending_write_pool_t pending_write_pool;
    int write_pending;  // Flag indicating if EPOLLOUT is registered

    int user_count;
    volatile bool remove_pending;
    bool skip_message;  // If we're skipping oversized message
} ce_connection_t;

// Worker context structure
typedef struct ce_worker_context_s {
    ce_pool_t *pool;
    int thread_index;
    pthread_t thread_id;
    int epoll_fd;  // Each worker has its own epoll instance
    ce_connection_t **connections;  // Array of pointers to assigned connections
    int *connection_fds;  // Array of file descriptors for assigned connections
    size_t connection_count;
    size_t connection_capacity;
    pthread_mutex_t connections_mutex;  // Mutex to protect connections array
} ce_worker_context_t;

// Main pool structure
struct ce_pool_s {
    int epoll_fd;  // Main epoll for server socket and control pipe
    int master_socket;
    int control_pipe[2];
    ce_connection_t **connections;  // All connections (global)
    size_t connections_count;
    size_t connections_capacity;
    ce_worker_context_t *workers;
    int workers_count;
    bool running;
    
    // Default handlers and settings
    ce_read_handler_pt default_handler;
    ce_close_handler_pt default_close_handler;
    void *default_user_data;
    char *delimiter;
    size_t delimiter_len;
    size_t max_message_size;  // Not including delimiter

    // Configuration
    int *cpu_cores_list;
    int cpu_cores_count;
    
    // Thread synchronization
    pthread_mutex_t global_connections_mutex;  // Mutex for global connections array
    pthread_mutex_t accept_mutex;  // Mutex for accept operations
    int next_worker_assignment;  // Index for round-robin assignment
    
    // Cleanup synchronization
    bool cleanup_started;  // Flag to prevent multiple cleanup attempts
    bool use_exclusive_accept;  // Flag to enable EPOLLEXCLUSIVE for accept operations

    // Statistics
    CE_ATOMIC size_t memory_allocation_failures; // Count of memory allocation failures
};

// Public API functions
ce_pool_t* ce_pool_create(size_t max_connections);
int ce_pool_add_server(ce_pool_t *pool, int port, ce_read_handler_pt handler, void *user_data);
int ce_pool_add_worker_threads(ce_pool_t *pool, int worker_count);
int ce_pool_run_client(ce_pool_t *pool);
int ce_pool_run_server(ce_pool_t *pool);
int ce_pool_stop(ce_pool_t *pool);
int ce_pool_destroy(ce_pool_t *pool);
int ce_read_until(ce_pool_t *pool, ce_connection_t *conn);
int ce_pool_set_cpu_affinity(ce_pool_t *pool, int *cpu_list, int cpu_count);
int ce_pool_set_delimiter(ce_pool_t *pool, const char *delimiter, size_t delimiter_len);
int ce_pool_set_default_user_data(ce_pool_t *pool, void *user_data);
int ce_pool_connect_to_server(ce_pool_t *pool, const char *host, uint16_t port, ce_read_handler_pt handler, ce_close_handler_pt close_handler, void *user_data);
int ce_pool_remove_connection(ce_pool_t *pool, int fd);
int ce_pool_set_close_handler(ce_pool_t *pool, int fd, ce_close_handler_pt handler, void *user_data);
int ce_pool_set_exclusive_accept(ce_pool_t *pool, bool exclusive);
int ce_pool_send(ce_pool_t *pool, int fd, const char *data, size_t len);
int ce_pool_send_str(ce_pool_t *pool, int fd, const char *str);
void ce_get_stats(size_t *current_connections, size_t *total_connected, size_t *total_disconnected);
int ce_pool_stats(ce_pool_t *pool, ce_stats_t *stats);

#ifdef __cplusplus
}
#endif

#endif /* NEW_CEPOOL_H */
