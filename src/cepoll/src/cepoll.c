// src/cepoll/src/cepoll.c
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include "cepoll.h"
#include "cepoll_settings.h"
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
#include <sys/epoll.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <pthread.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <unistd.h>
#include <sys/types.h>
#include <sched.h>
#include <stdbool.h>

// Global statistics for all pools
// For now, we'll return placeholder values to avoid crashes in tests that call ce_get_stats
// These will be properly implemented once we resolve the threading issues

// Helper function to make socket non-blocking
static int ce_make_socket_non_blocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags == -1) {
        return -1;
    }

    flags |= O_NONBLOCK;
    int s = fcntl(fd, F_SETFL, flags);
    if (s == -1) {
        return -1;
    }

    return 0;
}

// Helper function to resize buffer
static int ce_resize_buffer(ce_connection_t *conn, size_t new_size) {
    void *new_buffer = realloc(conn->buffer, new_size);
    if (!new_buffer) {
        return -1;
    }
    CEPOLL_DEBUG_PRINT("Resizing buffer for fd=%d from %lu to %lu", conn->fd, conn->buffer_size, new_size);

    conn->buffer = new_buffer;
    conn->buffer_size = new_size;
    return 0;
}

// Check if buffer needs to be expanded and expand if necessary
static int ce_check_buffer_size(ce_pool_t *pool, ce_connection_t *conn) {
    const size_t max_buffer_size = (pool->max_message_size + pool->delimiter_len + 15) & ~15u;
    if (conn->buffer_size >= max_buffer_size)
        return 0;

    // Calculate new size - expand to next multiple of CEPOOL_BUFFER_SIZE that fits required_size
    size_t new_size = conn->buffer_size + conn->buffer_size / 4; // equivalent to * 1.25 without float
    new_size += CEPOOL_BUFFER_SIZE; // avoid too small steps
    new_size = (new_size + 15) & ~15u;

    if (new_size > max_buffer_size)
        new_size = max_buffer_size;

    return ce_resize_buffer(conn, new_size);
}

// Helper function to call connection handler with zero length data
static int ce_connection_handler_zero_length(ce_pool_t *pool, int client_socket, ce_connection_t *conn) {
    if (!conn->handler) {
        return 0; // No handler to call
    }

    CEPOLL_DEBUG_PRINT("Calling handler with zero length for new connection fd=%d", client_socket);
    return conn->handler(pool, client_socket, NULL, 0, conn->user_data);
}

// Create a new event loop pool
ce_pool_t* ce_pool_create(size_t max_connections) {
    ce_pool_t *pool = calloc(1, sizeof(ce_pool_t));
    if (!pool) {
        return NULL;
    }

    pool->epoll_fd = epoll_create1(0);
    if (pool->epoll_fd == -1) {
        free(pool);
        return NULL;
    }

    // Create a control pipe for interrupting epoll_wait
    if (pipe(pool->control_pipe) == -1) {
        close(pool->epoll_fd);
        free(pool);
        return NULL;
    }

    // Make the write end of the control pipe non-blocking to prevent hangs on shutdown
    int flags = fcntl(pool->control_pipe[1], F_GETFL, 0);
    if (flags == -1 || fcntl(pool->control_pipe[1], F_SETFL, flags | O_NONBLOCK) == -1) {
        close(pool->control_pipe[0]);
        close(pool->control_pipe[1]);
        close(pool->epoll_fd);
        free(pool);
        return NULL;
    }

    // Add the read end of the control pipe to epoll
    struct epoll_event event;
    event.data.fd = pool->control_pipe[0];
    event.events = EPOLLIN | EPOLLET;
    if (epoll_ctl(pool->epoll_fd, EPOLL_CTL_ADD, pool->control_pipe[0], &event) == -1) {
        close(pool->control_pipe[0]);
        close(pool->control_pipe[1]);
        close(pool->epoll_fd);
        free(pool);
        return NULL;
    }

    // Initialize connections array
    pool->connections = malloc(max_connections * sizeof(ce_connection_t*));
    if (!pool->connections) {
        close(pool->control_pipe[0]);
        close(pool->control_pipe[1]);
        close(pool->epoll_fd);
        free(pool);
        return NULL;
    }
    pool->connections_capacity = max_connections;
    pool->connections_count = 0;

    pool->running = true;
    pool->workers_count = 0;
    pool->workers = NULL;
    pool->master_socket = -1;
    pool->cleanup_started = false;  // Initialize cleanup flag
    pool->use_exclusive_accept = false;  // Default to false for backward compatibility
    pool->max_message_size = 4*1024;

    // Initialize default delimiter
    const char* default_delim = "\n";
    pool->delimiter = malloc(strlen(default_delim) + 1);
    if (pool->delimiter) {
        strcpy(pool->delimiter, default_delim);
        pool->delimiter_len = 1;
    } else {
        pool->delimiter = NULL;
        pool->delimiter_len = 0;
    }

    // Initialize CPU affinity configuration
    pool->cpu_cores_list = NULL;
    pool->cpu_cores_count = 0;
    pool->next_worker_assignment = 0;

    // Initialize mutexes
    if (pthread_mutex_init(&pool->global_connections_mutex, NULL) != 0) {
        free(pool->delimiter);
        free(pool->connections);
        close(pool->control_pipe[0]);
        close(pool->control_pipe[1]);
        close(pool->epoll_fd);
        free(pool);
        return NULL;
    }
    if (pthread_mutex_init(&pool->accept_mutex, NULL) != 0) {
        pthread_mutex_destroy(&pool->global_connections_mutex);
        free(pool->delimiter);
        free(pool->connections);
        close(pool->control_pipe[0]);
        close(pool->control_pipe[1]);
        close(pool->epoll_fd);
        free(pool);
        return NULL;
    }

    // Initialize statistics
    #ifdef CE_ATOMIC
        ce_atomic_init(&pool->memory_allocation_failures, 0);
    #else
        pool->memory_allocation_failures = 0;
    #endif

    return pool;
}

// Helper function to allocate a pending write structure from the pool
static ce_pending_write_t* ce_pool_alloc_pending_write(ce_pool_t *pool, ce_connection_t *conn, const char *data, size_t len) {
    if (!pool || !data || len == 0) {
        return NULL;
    }

    ce_pending_write_t *write_node = NULL;

    // Check if we have any free structures in the pool
    if (conn->pending_write_pool.free_count > 0) {
        // Use a free structure from the pool
        size_t index = conn->pending_write_pool.free_indices[--conn->pending_write_pool.free_count];
        write_node = &conn->pending_write_pool.pool[index];
    } else if (conn->pending_write_pool.pool_size < conn->pending_write_pool.pool_capacity) {
        // Allocate a new structure from the pre-allocated pool
        size_t index = conn->pending_write_pool.pool_size++;
        write_node = &conn->pending_write_pool.pool[index];
    } else {
        // Pool is full
        CEPOLL_DEBUG_PRINT("ce_pool_alloc_pending_write: memory allocation failed for %zu bytes for fd=%d, pool is full", len, conn->fd);
        // Increment failure counter
        #ifdef CE_ATOMIC
            ce_atomic_fetch_add(&pool->memory_allocation_failures, 1);
        #else
            __sync_fetch_and_add(&pool->memory_allocation_failures, 1);
        #endif
        return NULL;
    }

    // Allocate separately via malloc for larger data or when pool is full
    write_node->data = malloc(len);
    if (!write_node->data) {
        CEPOLL_DEBUG_PRINT("ce_pool_alloc_pending_write: memory allocation failed for %zu bytes", len);
        // Increment failure counter
        #ifdef CE_ATOMIC
            ce_atomic_fetch_add(&pool->memory_allocation_failures, 1);
        #else
            __sync_fetch_and_add(&pool->memory_allocation_failures, 1);
        #endif
        // Mark this as free again since allocation failed
        if (conn->pending_write_pool.free_count < conn->pending_write_pool.pool_capacity) {
            conn->pending_write_pool.free_indices[conn->pending_write_pool.free_count++] =
                (size_t)(write_node - conn->pending_write_pool.pool);  // Calculate index
        }
        return NULL;
    }
    memcpy(write_node->data, data, len);

    write_node->len = len;
    write_node->sent = 0;
    write_node->next = NULL;

    return write_node;
}

// Helper function to return a pending write structure to the pool
// Should be called under conn->write_mutex
static void ce_pool_free_pending_write(ce_connection_t *conn, ce_pending_write_t *write_node) {
    if (!conn || !write_node) {
        return;
    }

    free(write_node->data);
    write_node->data = NULL;

    // Add this structure back to the free list
    if (conn->pending_write_pool.free_count < conn->pending_write_pool.pool_capacity) {
        size_t index = (size_t)(write_node - conn->pending_write_pool.pool);
        conn->pending_write_pool.free_indices[conn->pending_write_pool.free_count++] = index;
    }
}

// Helper function to add a pending write to a connection
// Should be called under conn->write_mutex
static int ce_add_pending_write_with_pool(ce_pool_t *pool, ce_connection_t *conn, const char *data, size_t len) {
    if (!pool || !conn || !data || len == 0) {
        return -1;
    }

    ce_pending_write_t *new_write = ce_pool_alloc_pending_write(pool, conn, data, len);
    if (!new_write) {
        // Memory is not allocated, but it is not the reason to close connection
        return 0;
    }

    if (!conn->pending_writes_head) {
        conn->pending_writes_head = new_write;
        conn->pending_writes_tail = new_write;
    } else {
        conn->pending_writes_tail->next = new_write;
        conn->pending_writes_tail = new_write;
    }

    return 0;
}

// Function to process pending writes for a connection
// Returns 1 if more writes are pending, 0 if all writes are complete, -1 on error
// Should be called under conn->write_mutex
static int ce_process_pending_writes(ce_connection_t *conn) {

	CEPOLL_DEBUG_PRINT("ce_process_pending_writes: processing pending writes for fd=%d", conn->fd);

	ce_pending_write_t *current = conn->pending_writes_head;
	if (!current) {
		CEPOLL_DEBUG_PRINT("ce_process_pending_writes: no pending writes for fd=%d", conn->fd);
		return 0;
	}

	while (1) {
		CEPOLL_DEBUG_PRINT("ce_process_pending_writes: about to send %zu bytes (sent %zu of %zu) for fd=%d",
				current->len - current->sent, current->sent, current->len, conn->fd);
		ssize_t sent = send(conn->fd, current->data + current->sent,
				current->len - current->sent, MSG_NOSIGNAL);
		if (sent > 0) {
			CEPOLL_DEBUG_PRINT("ce_process_pending_writes: sent %zd bytes for fd=%d", sent, conn->fd);
			current->sent += (size_t)sent;
		} else if (sent == 0) {
			// Should never happen. Jolyk.
			CEPOLL_DEBUG_PRINT("ce_process_pending_writes: send() unexpectedly returned 0 for fd=%d", conn->fd);
			return -1;
		} else if (sent < 0) {
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				// Would block, leave data for next iteration
				CEPOLL_DEBUG_PRINT("ce_process_pending_writes: would block for fd=%d", conn->fd);
				break;
			} else {
				// Error sending
				CEPOLL_DEBUG_PRINT("ce_process_pending_writes: error sending for fd=%d, errno: %d", conn->fd, errno);
				return -1;
			}
		}

		if (current->sent < current->len) {
			// Partial send, need to continue later
			CEPOLL_DEBUG_PRINT("ce_process_pending_writes: partial send, continuing later for fd=%d", conn->fd);
			break;
		}

		// Finished sending this chunk, move to next
		CEPOLL_DEBUG_PRINT("ce_process_pending_writes: completed chunk for fd=%d, moving to next", conn->fd);
		ce_pending_write_t *to_free = current;
		current = current->next;
		ce_pool_free_pending_write(conn, to_free);
		conn->pending_writes_head = current;

		if (!current) {
			conn->pending_writes_tail = NULL;
			CEPOLL_DEBUG_PRINT("ce_process_pending_writes: no more pending writes for fd=%d", conn->fd);
			break;
		}
	} // while send

	int more_pending = conn->pending_writes_head != NULL;

	CEPOLL_DEBUG_PRINT("ce_process_pending_writes: returning %s for fd=%d",
			more_pending ? "1 (more pending)" : "0 (all done)", conn->fd);

	return more_pending ? 1 : 0;
}

// Helper function to free all pending writes for a connection
static void ce_free_pending_writes_with_pool(ce_pool_t *pool, ce_connection_t *conn) {
    if (!pool || !conn) return;

    pthread_mutex_lock(&conn->write_mutex);

    ce_pending_write_t *current = conn->pending_writes_head;
    while (current) {
        ce_pending_write_t *to_free = current;
        current = current->next;

        // Free using our memory pool instead of free()
        ce_pool_free_pending_write(conn, to_free);
    }

    conn->pending_writes_head = NULL;
    conn->pending_writes_tail = NULL;

    pthread_mutex_unlock(&conn->write_mutex);
}

static ce_connection_t* ce_pool_add_global_connection(ce_pool_t *pool) {
    pthread_mutex_lock(&pool->global_connections_mutex);
    if (pool->connections_count >= pool->connections_capacity) {
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }

    ce_connection_t *conn = malloc(sizeof(ce_connection_t));
    if (!conn) {
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }

    memset(conn, 0, sizeof(ce_connection_t));

    // Initialize buffer mutex
    if (pthread_mutex_init(&conn->buffer_mutex, NULL) != 0) {
        free(conn);
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }

    // Initialize pending writes mutex
    if (pthread_mutex_init(&conn->write_mutex, NULL) != 0) {
        pthread_mutex_destroy(&conn->buffer_mutex);
        free(conn);
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }

    // Allocate initial buffer
    conn->buffer = malloc(CEPOOL_BUFFER_SIZE);
    if (!conn->buffer) {
        pthread_mutex_destroy(&conn->buffer_mutex);
        free(conn);
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }
    conn->buffer_size = CEPOOL_BUFFER_SIZE;
    conn->buffer_len = 0;

    // Set up the pool with initial capacity for pending write structures
    conn->pending_write_pool.pool_capacity = CEPOLL_PENDING_WRITE_POOL_INIT_CAPACITY;  // Initial capacity for structures
    conn->pending_write_pool.pool_size = 0;
    conn->pending_write_pool.free_count = 0;

    // Allocate the pool of structures
    conn->pending_write_pool.pool = malloc(conn->pending_write_pool.pool_capacity *
                                          sizeof(ce_pending_write_t));
    if (!conn->pending_write_pool.pool) {
        free(conn->buffer);
        pthread_mutex_destroy(&conn->buffer_mutex);
        free(conn);
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }

    // Allocate the free indices array
    conn->pending_write_pool.free_indices = malloc(conn->pending_write_pool.pool_capacity *
                                                   sizeof(size_t));
    if (!conn->pending_write_pool.free_indices) {
        free(conn->pending_write_pool.pool);
        free(conn->buffer);
        pthread_mutex_destroy(&conn->buffer_mutex);
        free(conn);
        pthread_mutex_unlock(&pool->global_connections_mutex);
        return NULL;
    }

    conn->user_count = 1;
    pool->connections[pool->connections_count] = conn;
    pool->connections_count++;

    pthread_mutex_unlock(&pool->global_connections_mutex);
    return conn;
}

static void ce_delete_conn(ce_pool_t *pool, ce_connection_t *conn)
{
    // Call close handler if it exists
    if (conn->close_handler) {
        conn->close_handler(pool, conn->fd, conn->user_data);
    }

    // Free resources
    ce_free_pending_writes_with_pool(pool, conn);
    free(conn->buffer);
    pthread_mutex_destroy(&conn->buffer_mutex);
    pthread_mutex_destroy(&conn->write_mutex);
    conn->user_data = NULL; // error catcher

    // Free pending write pool resources
    free(conn->pending_write_pool.pool);
    free(conn->pending_write_pool.free_indices);

    // Let's close be last action
    close(conn->fd);
    free(conn);
}

// Release or remove a connection from the global connections array
static int ce_release_global_connection(ce_pool_t *pool, ce_connection_t *conn) {
    int ret;

    if (!pool || !conn)
        return -1;

    pthread_mutex_lock(&pool->global_connections_mutex);

    if (--conn->user_count > 0 || !conn->remove_pending) {
        goto ret0;
    }

    ce_delete_conn(pool, conn); // TODO: call it after unlocking mutex

    // Shift remaining connections
    for (size_t i = 0; i < pool->connections_count; i++) {
        if (pool->connections[i] == conn) {
            for (size_t j = i; j < pool->connections_count - 1; j++) {
                pool->connections[j] = pool->connections[j + 1];
            }
            pool->connections_count--;
            break;
        }
    }

ret0:
    ret = 0;
    pthread_mutex_unlock(&pool->global_connections_mutex);
    return ret;
}

// Find a connection in the global array by fd and increase user count
static ce_connection_t* ce_acquire_global_connection(ce_pool_t *pool, int fd) {
    pthread_mutex_lock(&pool->global_connections_mutex);
    ce_connection_t *conn = NULL;
    for (size_t i = 0; i < pool->connections_count; i++) {
        if (pool->connections[i] && pool->connections[i]->fd == fd) {
            conn = pool->connections[i];
            conn->user_count++;
            break;
        }
    }
    pthread_mutex_unlock(&pool->global_connections_mutex);
    return conn;
}

// Accept thread function - handles accepting new connections and assigning them to workers
static void* ce_accept_thread(void *arg) {
    ce_pool_t *pool = (ce_pool_t *)arg;
    
    CEPOLL_DEBUG_PRINT("Accept thread starting");
    
    struct epoll_event events[CEPOOL_MAX_EVENTS];
    // Counter to track number of accepted connections for EPOLLEXCLUSIVE distribution
    int connection_count = 0;
    while (pool->running) {
        CEPOLL_DEBUG_PRINT("Accept thread about to epoll_wait on master socket");
        int num_events = epoll_wait(pool->epoll_fd, events, CEPOOL_MAX_EVENTS, 100);
        CEPOLL_DEBUG_PRINT("Accept thread returned from epoll_wait with %d events", num_events);

        if (num_events == -1) {
            if (errno == EINTR || !pool->running) {
                break;  // Interrupted by signal or shutdown
            }
            CEPOLL_DEBUG_PRINT("Accept thread epoll_wait error: %s", strerror(errno));
            break;
        }

        for (int i = 0; i < num_events; i++) {
            // Check if this is the control pipe event - if so, exit loop
            if (events[i].data.fd == pool->control_pipe[0]) {
                CEPOLL_DEBUG_PRINT("Accept thread received control pipe event, shutting down");
                pool->running = false;
                break; // Use break instead of goto to ensure proper cleanup
            }

            // Handle the server socket for accepting new connections
            if (events[i].data.fd == pool->master_socket) {
                pthread_mutex_lock(&pool->accept_mutex);
                CEPOLL_DEBUG_PRINT("Accept thread acquiring accept mutex");

                int client_socket;
                struct sockaddr_in client_addr;
                socklen_t client_len = sizeof(client_addr);

                while ((client_socket = accept(pool->master_socket, (struct sockaddr *)&client_addr, &client_len)) > 0) {
                    CEPOLL_DEBUG_PRINT("Accept thread: Accepted new client connection, fd=%d", client_socket);

                    if (ce_make_socket_non_blocking(client_socket) == 0) {
                        // Create new connection structure
                        ce_connection_t *conn = ce_pool_add_global_connection(pool);
                        if (!conn) {
                            CEPOLL_DEBUG_PRINT("Accept thread: Failed to add connection to global array");
                            close(client_socket);
                            continue;
                        }

                        conn->fd = client_socket;
                        conn->handler = pool->default_handler;
                        conn->close_handler = pool->default_close_handler;
                        conn->user_data = pool->default_user_data;
                        // Use the delimiter configured for the pool
                        conn->addr = client_addr;
                        conn->assigned_worker_index = -1;  // Will be assigned below

                        // Assign this connection to a worker thread
                        if (pool->workers_count > 0) {
                            // Use round-robin to assign to a worker
                            int worker_idx = __atomic_fetch_add(&pool->next_worker_assignment, 1, __ATOMIC_SEQ_CST) % pool->workers_count;

                            // Add to worker's connection list
                            pthread_mutex_lock(&pool->workers[worker_idx].connections_mutex);
                            if (pool->workers[worker_idx].connection_count >= pool->workers[worker_idx].connection_capacity) {
                                // Expand the array if needed
                                size_t new_capacity = pool->workers[worker_idx].connection_capacity * 2;
                                int *new_array = realloc(pool->workers[worker_idx].connection_fds,
                                                        new_capacity * sizeof(int));
                                ce_connection_t **new_conn_array = realloc(pool->workers[worker_idx].connections,
                                                                         new_capacity * sizeof(ce_connection_t*));
                                if (!new_array || !new_conn_array) {
                                    if (new_array) free(new_array);
                                    if (new_conn_array) free(new_conn_array);
                                    pthread_mutex_unlock(&pool->workers[worker_idx].connections_mutex);
                                    conn->remove_pending = true;
                                    ce_release_global_connection(pool, conn);
                                    continue;
                                }
                                pool->workers[worker_idx].connection_fds = new_array;
                                pool->workers[worker_idx].connections = new_conn_array;
                                pool->workers[worker_idx].connection_capacity = new_capacity;
                            }

                            pool->workers[worker_idx].connection_fds[pool->workers[worker_idx].connection_count] = client_socket;
                            pool->workers[worker_idx].connections[pool->workers[worker_idx].connection_count] = conn;
                            pool->workers[worker_idx].connection_count++;

                            // Mark this connection as assigned to this worker
                            conn->assigned_worker_index = worker_idx;

                            // Add the fd to the worker's epoll instance
                            struct epoll_event event;
                            event.data.fd = client_socket;
                            event.events = EPOLLIN | EPOLLET;  // Use edge-triggered mode
                            int s = epoll_ctl(pool->workers[worker_idx].epoll_fd, EPOLL_CTL_ADD, client_socket, &event);
                            if (s == -1) {
                                CEPOLL_DEBUG_PRINT("epoll_ctl failed for fd=%d on worker %d, errno: %s",
                                                  client_socket, worker_idx, strerror(errno));

                                pool->workers[worker_idx].connection_count--;
                                pthread_mutex_unlock(&pool->workers[worker_idx].connections_mutex);
                                conn->remove_pending = true;
                                ce_release_global_connection(pool, conn);
                                continue;
                            }
                            // Call handler with zero length to signal new connection
                            int result = ce_connection_handler_zero_length(pool, client_socket, conn);
                            if (result < 0) {
                                // Handler indicated error, cleanup
                                CEPOLL_DEBUG_PRINT("Handler returned error for new connection fd=%d", client_socket);
                                epoll_ctl(pool->workers[worker_idx].epoll_fd, EPOLL_CTL_DEL, client_socket, NULL);
                                pthread_mutex_unlock(&pool->workers[worker_idx].connections_mutex);
                                conn->remove_pending = true;
                                ce_release_global_connection(pool, conn);
                                continue;
                            }

                            pthread_mutex_unlock(&pool->workers[worker_idx].connections_mutex);

                            CEPOLL_DEBUG_PRINT("Assigned connection fd=%d to worker thread %d", client_socket, worker_idx);
                        } else {
                            // No workers - this shouldn't happen in multithreaded mode, but handle it
                            CEPOLL_DEBUG_PRINT("No workers available to assign connection %d", client_socket);
                            conn->remove_pending = true;
                            ce_release_global_connection(pool, conn);
                            continue;
                        }

                        ce_release_global_connection(pool, conn);
                        // Increment connection counter
                        connection_count++;
                    } else {
                        CEPOLL_DEBUG_PRINT("Accept thread: Failed to make client socket non-blocking");
                        close(client_socket);
                    }
                } // while(accept)

                if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    CEPOLL_DEBUG_PRINT("Accept thread accept() error: %s", strerror(errno));
                } else {
                    CEPOLL_DEBUG_PRINT("Accept thread: No more pending connections to accept");
                }

                pthread_mutex_unlock(&pool->accept_mutex);

                // If using exclusive accept and we've accepted a certain number of connections,
                // re-add the master socket to epoll to help with fair distribution
                if (pool->use_exclusive_accept && connection_count >= CEPOLL_REORDER_ACCEPT_EVENTS_INTERVAL) {
                    // Remove and re-add the master socket to help with event distribution
                    struct epoll_event event;
                    event.data.fd = pool->master_socket;
                    event.events = EPOLLIN | EPOLLET;
                    if (pool->use_exclusive_accept) {
                        event.events |= EPOLLEXCLUSIVE;
                    }

                    epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, pool->master_socket, NULL);
                    if (epoll_ctl(pool->epoll_fd, EPOLL_CTL_ADD, pool->master_socket, &event) == -1) {
                        CEPOLL_DEBUG_PRINT("Failed to re-add master socket to epoll for fair distribution");
                    } else {
                        CEPOLL_DEBUG_PRINT("Re-added master socket to epoll for fair distribution");
                        connection_count = 0; // Reset the counter
                    }
                }
            }
        }
    }

    CEPOLL_DEBUG_PRINT("Accept thread exiting");
    return NULL;
}

// Helper function to remove a connection from the worker thread
static void ce_worker_remove_connection(ce_worker_context_t *ctx, ce_pool_t *pool, int fd, ce_connection_t *conn) {
    if (!ctx || !pool || fd < 0) {
        return;
    }

    // Remove from worker's epoll
    epoll_ctl(ctx->epoll_fd, EPOLL_CTL_DEL, fd, NULL);

    // Remove from worker's connection list
    pthread_mutex_lock(&ctx->connections_mutex);
    for (size_t j = 0; j < ctx->connection_count; j++) {
        if (ctx->connection_fds[j] == fd) {
            for (size_t k = j; k < ctx->connection_count - 1; k++) {
                ctx->connection_fds[k] = ctx->connection_fds[k + 1];
                ctx->connections[k] = ctx->connections[k + 1];
            }
            ctx->connection_count--;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->connections_mutex);

    conn->remove_pending = true;
    ce_release_global_connection(pool, conn);
}

static void ce_worker_accept_connections(ce_worker_context_t* ctx, ce_pool_t* pool, int thread_index) {
    // Accept new connections
    int client_socket;
    struct sockaddr_in client_addr;
    // Counter to track number of accepted connections for EPOLLEXCLUSIVE distribution
    int connection_count = 0;
    socklen_t client_len = sizeof(client_addr);

    while ((client_socket =
                accept(pool->master_socket, (struct sockaddr*)&client_addr, &client_len)) > 0) {
        if (ce_make_socket_non_blocking(client_socket) == 0) {
            // Create new connection structure
            ce_connection_t* conn = ce_pool_add_global_connection(pool);
            if (conn) {
                conn->fd = client_socket;
                conn->handler = pool->default_handler;
                conn->close_handler = pool->default_close_handler;
                conn->user_data = pool->default_user_data;
                conn->addr = client_addr;

                // Assign this connection to this worker thread
                conn->assigned_worker_index = thread_index;

                // Add the fd to this worker's epoll instance
                struct epoll_event event;
                event.data.fd = client_socket;
                event.events = EPOLLIN | EPOLLET;  // Use edge-triggered mode
                int s = epoll_ctl(ctx->epoll_fd, EPOLL_CTL_ADD, client_socket, &event);
                if (s == -1) {
                    CEPOLL_DEBUG_PRINT("epoll_ctl failed for fd=%d on worker %d, errno: %s",
                                       client_socket, thread_index, strerror(errno));
                    conn->remove_pending = true;
                    ce_release_global_connection(pool, conn);
                    continue;
                }

                // Add to this worker's connection list
                pthread_mutex_lock(&ctx->connections_mutex);
                if (ctx->connection_count >= ctx->connection_capacity) {
                    // Expand the array if needed
                    size_t new_capacity = ctx->connection_capacity * 2;
                    int* new_array = realloc(ctx->connection_fds, new_capacity * sizeof(int));
                    ce_connection_t** new_conn_array =
                        realloc(ctx->connections, new_capacity * sizeof(ce_connection_t*));
                    if (!new_array || !new_conn_array) {
                        if (new_array)
                            free(new_array);
                        if (new_conn_array)
                            free(new_conn_array);
                        pthread_mutex_unlock(&ctx->connections_mutex);
                        epoll_ctl(ctx->epoll_fd, EPOLL_CTL_DEL, client_socket, NULL);
                        conn->remove_pending = true;
                        ce_release_global_connection(pool, conn);
                        continue;
                    }
                    ctx->connection_fds = new_array;
                    ctx->connections = new_conn_array;
                    ctx->connection_capacity = new_capacity;
                }

                ctx->connection_fds[ctx->connection_count] = client_socket;
                ctx->connections[ctx->connection_count] = conn;
                ctx->connection_count++;
                pthread_mutex_unlock(&ctx->connections_mutex);

                // Call handler with zero length to signal new connection
                int result = ce_connection_handler_zero_length(pool, client_socket, conn);
                if (result < 0) {
                    // Handler indicated error, cleanup
                    CEPOLL_DEBUG_PRINT("Handler returned error for new connection fd=%d", client_socket);
                    epoll_ctl(ctx->epoll_fd, EPOLL_CTL_DEL, client_socket, NULL);
                    conn->remove_pending = true;
                    ce_release_global_connection(pool, conn);
                    continue;
                }

                ce_release_global_connection(pool, conn);

                CEPOLL_DEBUG_PRINT("Assigned connection fd=%d to worker thread %d", client_socket,
                                   thread_index);

                // Increment connection counter for EPOLLEXCLUSIVE fairness
                connection_count++;
            } else {
                close(client_socket);
            }
        } else {
            close(client_socket);
        }
    }

    if (errno != EAGAIN && errno != EWOULDBLOCK) {
        CEPOLL_DEBUG_PRINT("Worker thread %d accept() error: %s", thread_index, strerror(errno));
    } else {
        CEPOLL_DEBUG_PRINT("Worker thread %d: No more pending connections to accept", thread_index);
    }

    // If we've accepted a certain number of connections,
    // re-add the master socket to this worker's epoll to help with fair distribution
    if (pool->use_exclusive_accept && connection_count >= CEPOLL_REORDER_ACCEPT_EVENTS_INTERVAL) {
        // Remove and re-add the master socket to help with event distribution
        struct epoll_event event;
        event.data.fd = pool->master_socket;
        event.events = EPOLLIN | EPOLLET | EPOLLEXCLUSIVE;

        epoll_ctl(ctx->epoll_fd, EPOLL_CTL_DEL, pool->master_socket, NULL);
        if (epoll_ctl(ctx->epoll_fd, EPOLL_CTL_ADD, pool->master_socket, &event) == -1) {
            CEPOLL_DEBUG_PRINT(
                "Worker %d: Failed to re-add master socket to epoll for fair distribution",
                thread_index);
        } else {
            CEPOLL_DEBUG_PRINT("Worker %d: Re-added master socket to epoll for fair distribution",
                               thread_index);
            connection_count = 0;  // Reset the counter
        }
    }
}

static int ce_worker_process_connections(ce_pool_t* pool,
                                         int thread_index, int fd, ce_connection_t* conn) {
	(void)thread_index;  // used only for debug prints
	CEPOLL_DEBUG_PRINT("Worker thread %d processing data for client fd=%d", thread_index, fd);

	// Read data in a loop for edge-triggered mode
	while (1) {
		size_t bytes_to_read = conn->buffer_size - conn->buffer_len;

		// Limit the single read to prevent potential issues with very large reads
		if (bytes_to_read > CEPOLL_MAX_READ_SIZE) {
			bytes_to_read = CEPOLL_MAX_READ_SIZE;
		}

		ssize_t bytes_read = recv(fd, (char*)conn->buffer + conn->buffer_len, bytes_to_read, 0);

		if (bytes_read > 0) {
			conn->buffer_len += (size_t)bytes_read;

			if (ce_read_until(pool, conn) < 0) {
				return -1;
			}

			if (conn->buffer_len == conn->buffer_size) {
				if (ce_check_buffer_size(pool, conn) < 0) {
					// Could not expand buffer, remove connection
					return -1;
				}
			}
		} else if (bytes_read == 0) {
			// Connection closed by peer
			CEPOLL_DEBUG_PRINT("Worker thread %d: connection fd=%d closed by peer", thread_index, fd);
			return -1;
		} else {  // bytes_read < 0
			if (errno == EAGAIN || errno == EWOULDBLOCK) {
				// No more data available right now
				break;
			} else {
				// Real error occurred
				CEPOLL_DEBUG_PRINT("Worker thread %d: real error on fd=%d, errno: %s", thread_index,
						fd, strerror(errno));
				return -1;
			}
		}
	}  // while() recv()

	return 0;
}

static int _ce_set_affinity(ce_pool_t* pool, int thread_index) {
	int result = 0;

	// Apply CPU affinity for this worker thread if configured
	if (pool->cpu_cores_list && pool->cpu_cores_count > 0) {
		cpu_set_t cpuset;
		CPU_ZERO(&cpuset);

		// Use thread-specific CPU core (round-robin if more threads than cores)
		int core_index = thread_index % pool->cpu_cores_count;
		int cpu_core = pool->cpu_cores_list[core_index];
		CPU_SET((size_t)cpu_core, &cpuset);

		result = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
	}
	return result;
}

// Worker thread function - handles only assigned connections
static void* ce_worker_thread(void* arg) {
	ce_worker_context_t* ctx = (ce_worker_context_t*)arg;
	ce_pool_t* pool = ctx->pool;
	int thread_index = ctx->thread_index;

	// Print debug info about thread creation
	CEPOLL_DEBUG_PRINT("Worker thread %d starting, thread_id=%lu", thread_index,
			(unsigned long)pthread_self());

	if (_ce_set_affinity(pool, thread_index) != 0) {
		printf("Failed to set CPU affinity for worker thread %d to core %d, error: %s",
				thread_index, pool->cpu_cores_list[0], strerror(errno));
		return NULL;
	}

	// Worker event loop - use the worker-specific epoll instance
	struct epoll_event events[CEPOOL_MAX_EVENTS];
	bool worker_running = true;

	CEPOLL_DEBUG_PRINT("Worker thread %d entering event loop with epoll_fd=%d", thread_index,
			ctx->epoll_fd);
	int timeout_ms = 200;

	while (worker_running && pool->running) {
		// CEPOLL_DEBUG_PRINT("Worker thread %d about to epoll_wait with timeout %d ms", thread_index, timeout_ms);

		int num_events = epoll_wait(ctx->epoll_fd, events, CEPOOL_MAX_EVENTS, timeout_ms);
		if (num_events > 0)
			CEPOLL_DEBUG_PRINT("Worker thread %d returned from epoll_wait with %d events",
					thread_index, num_events);

		if (num_events == -1) {
			if (errno == EINTR) {
				continue;
			}
			CEPOLL_DEBUG_PRINT("Worker thread %d epoll_wait error: %s", thread_index, strerror(errno));
			break;
		}

		for (int i = 0; i < num_events; i++) {
			int fd = events[i].data.fd;
			CEPOLL_DEBUG_PRINT("Worker thread %d processing event[%d]=0x%02x for fd=%d", thread_index, i,
					events[i].events, fd);

			// Check if this is the control pipe event - if so, exit loop
			if (fd == pool->control_pipe[0]) {
				worker_running = false;
				break; 
			}

			if (fd == pool->master_socket) {
				ce_worker_accept_connections(ctx, pool, thread_index);
			} else {
				// Handle data from existing connection (this worker only handles connections
				// assigned to it)

				// Find the connection in our assigned connections list
				ce_connection_t* conn = NULL;
				pthread_mutex_lock(&ctx->connections_mutex);
				for (size_t j = 0; j < ctx->connection_count; j++) {
					if (ctx->connection_fds[j] == fd) {
						conn = ctx->connections[j];
						break;
					}
				}
				pthread_mutex_unlock(&ctx->connections_mutex);
				if (conn == NULL) {
					// This shouldn't happen - we received an event for an fd not in our
					// connection list
					CEPOLL_DEBUG_PRINT("Worker thread %d received event for untracked fd=%d",
							thread_index, fd);
					continue;
				}

                // Yes, we do twice finding conn :(
                if (conn != ce_acquire_global_connection(pool, fd)) {
                    CEPOLL_DEBUG_PRINT("Worker thread %d has conn address problem for fd=%d", thread_index, fd);
                    continue;
                }

				// Check if this is a write event
				if (events[i].events & EPOLLOUT) {
					int result;
					// Handle write event - process pending writes
					pthread_mutex_lock(&conn->write_mutex);
					result = ce_process_pending_writes(conn);
					pthread_mutex_unlock(&conn->write_mutex);
					if (result == -1) {
						// Error in sending, close connection
						CEPOLL_DEBUG_PRINT(
								"Worker thread %d: error processing pending writes for fd=%d",
								thread_index, fd);
						ce_worker_remove_connection(ctx, pool, fd, conn);
						conn = NULL;  // Set conn to NULL to avoid using freed memory
						continue;
					}
					// If no more pending writes, remove EPOLLOUT from events
					if (result == 0 && conn) {
						struct epoll_event ev;
						ev.events = EPOLLIN | EPOLLET;
						ev.data.fd = fd;
						if (epoll_ctl(ctx->epoll_fd, EPOLL_CTL_MOD, fd, &ev) == 0) {
							conn->write_pending = 0;
						}
					}
				}

				// Check if this is a read event
				if (events[i].events & EPOLLIN) {
					int ret;

					pthread_mutex_lock(&conn->buffer_mutex);
					ret = ce_worker_process_connections(pool, thread_index, fd, conn);
					pthread_mutex_unlock(&conn->buffer_mutex);
					if (ret) {
						ce_worker_remove_connection(ctx, pool, fd, conn);
						conn = NULL;  // Set conn to NULL to avoid using freed memory
						continue;
					}
				}
				ce_release_global_connection(pool, conn);
			}  // else master_socket
		}  // for() events
	}  // while(running)

	CEPOLL_DEBUG_PRINT("Worker thread %d exiting", thread_index);
	return NULL;
}

// Add worker threads for scaling
int ce_pool_add_worker_threads(ce_pool_t *pool, int worker_count) {
    if (worker_count > CEPOOL_MAX_WORKERS) {
        worker_count = CEPOOL_MAX_WORKERS;
    }

    pool->workers = malloc((size_t)worker_count * sizeof(ce_worker_context_t));
    if (!pool->workers) {
        return -1;
    }

    pool->workers_count = worker_count;

    // Create worker threads
    for (int i = 0; i < worker_count; i++) {
        pool->workers[i].pool = pool;
        pool->workers[i].thread_index = i;
        pool->workers[i].thread_id = 0;  // Initialize to 0 to avoid invalid thread ID
        
        // Create individual epoll instance for each worker
        pool->workers[i].epoll_fd = epoll_create1(0);
        if (pool->workers[i].epoll_fd == -1) {
            CEPOLL_DEBUG_PRINT("Failed to create epoll instance for worker thread %d", i);
            // Clean up already created threads
            for (int j = 0; j <= i; j++) {
                if (pool->workers[j].epoll_fd != -1) {
                    close(pool->workers[j].epoll_fd);
                }
                if (pool->workers[j].connection_fds) {
                    free(pool->workers[j].connection_fds);
                }
                if (pool->workers[j].connections) {
                    free(pool->workers[j].connections);
                }
                pthread_mutex_destroy(&pool->workers[j].connections_mutex);
            }
            free(pool->workers);
            pool->workers = NULL;
            pool->workers_count = 0;
            return -1;
        }

        // Add the control pipe to each worker's epoll instance to allow stopping
        struct epoll_event control_event;
        control_event.data.fd = pool->control_pipe[0];
        control_event.events = EPOLLIN | EPOLLET;
        if (epoll_ctl(pool->workers[i].epoll_fd, EPOLL_CTL_ADD, pool->control_pipe[0], &control_event) == -1) {
            CEPOLL_DEBUG_PRINT("Failed to add control pipe to worker %d epoll instance", i);
            close(pool->workers[i].epoll_fd);
            // Clean up already created threads
            for (int j = 0; j < i; j++) {
                close(pool->workers[j].epoll_fd);
                free(pool->workers[j].connection_fds);
                free(pool->workers[j].connections);
                pthread_mutex_destroy(&pool->workers[j].connections_mutex);
            }
            free(pool->workers);
            pool->workers = NULL;
            pool->workers_count = 0;
            return -1;
        }
        
        // Initialize assigned connections tracking
        pool->workers[i].connection_fds = malloc(CEPOOL_MAX_EVENTS * sizeof(int));
        pool->workers[i].connections = malloc(CEPOOL_MAX_EVENTS * sizeof(ce_connection_t*));
        if (!pool->workers[i].connection_fds || !pool->workers[i].connections) {
            CEPOLL_DEBUG_PRINT("Failed to allocate connection arrays for worker thread %d", i);
            close(pool->workers[i].epoll_fd);
            if (pool->workers[i].connection_fds) free(pool->workers[i].connection_fds);
            if (pool->workers[i].connections) free(pool->workers[i].connections);
            // Clean up already created threads
            for (int j = 0; j < i; j++) {
                free(pool->workers[j].connection_fds);
                free(pool->workers[j].connections);
                close(pool->workers[j].epoll_fd);
                pthread_mutex_destroy(&pool->workers[j].connections_mutex);
            }
            free(pool->workers);
            pool->workers = NULL;
            pool->workers_count = 0;
            return -1;
        }
        pool->workers[i].connection_count = 0;
        pool->workers[i].connection_capacity = CEPOOL_MAX_EVENTS;
        
        // Initialize mutex for connections array
        if (pthread_mutex_init(&pool->workers[i].connections_mutex, NULL) != 0) {
            CEPOLL_DEBUG_PRINT("Failed to initialize connections_mutex for worker thread %d", i);
            free(pool->workers[i].connection_fds);
            free(pool->workers[i].connections);
            close(pool->workers[i].epoll_fd);
            // Clean up already created threads
            for (int j = 0; j < i; j++) {
                free(pool->workers[j].connection_fds);
                free(pool->workers[j].connections);
                close(pool->workers[j].epoll_fd);
                pthread_mutex_destroy(&pool->workers[j].connections_mutex);
            }
            free(pool->workers);
            pool->workers = NULL;
            pool->workers_count = 0;
            return -1;
        }

        int result = pthread_create(&pool->workers[i].thread_id, NULL, ce_worker_thread, &pool->workers[i]);
        if (result != 0) {
            CEPOLL_DEBUG_PRINT("Failed to create worker thread %d", i);
            // Reset the thread_id to 0 since pthread_create failed
            pool->workers[i].thread_id = 0;
            pthread_mutex_destroy(&pool->workers[i].connections_mutex);
            free(pool->workers[i].connection_fds);
            free(pool->workers[i].connections);
            close(pool->workers[i].epoll_fd);
            // Clean up already created threads
            for (int j = 0; j < i; j++) {
                if (pool->workers[j].thread_id != 0) {
                    pthread_cancel(pool->workers[j].thread_id);
                    pthread_join(pool->workers[j].thread_id, NULL);
                    pool->workers[j].thread_id = 0;  // Reset to avoid re-joining
                }
                pthread_mutex_destroy(&pool->workers[j].connections_mutex);
                free(pool->workers[j].connection_fds);
                free(pool->workers[j].connections);
                close(pool->workers[j].epoll_fd);
            }
            free(pool->workers);
            pool->workers = NULL;
            pool->workers_count = 0;
            return -1;
        }
    }

    return 0;
}

static int _set_pool_affinity(ce_pool_t *pool)
{
	int result = 0;

	// Apply CPU affinity for the main thread if configured
	if (pool->cpu_cores_list && pool->cpu_cores_count > 0) {
		cpu_set_t cpuset;
		CPU_ZERO(&cpuset);
		int cpu_core = pool->cpu_cores_list[0];
		CPU_SET((size_t)cpu_core, &cpuset);

		result = pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
		if (result != 0) {
			CEPOLL_DEBUG_PRINT("Failed to set main thread CPU affinity to core %d, error: %s",
					cpu_core, strerror(errno));
		} else {
			CEPOLL_DEBUG_PRINT("Successfully set main thread CPU affinity to core %d", cpu_core);
		}
	}
	return result;
}

int ce_pool_run_server(ce_pool_t *pool) {
    // Add the master socket to the main epoll so accept thread can monitor it
    struct epoll_event event;

    if (!pool)
        return -1;

    event.data.fd = pool->master_socket;
    // Use EPOLLEXCLUSIVE if enabled for better performance with multiple worker threads
    event.events = EPOLLIN | EPOLLET;
    if (pool->use_exclusive_accept) {
        event.events |= EPOLLEXCLUSIVE;
    }
    if (epoll_ctl(pool->epoll_fd, EPOLL_CTL_ADD, pool->master_socket, &event) == -1) {
        CEPOLL_DEBUG_PRINT("Failed to add master socket to main epoll");
        return -1;
    }

    // If using exclusive accept, also add the server socket to each worker's epoll
    // This enables each worker to accept new connections directly
    if (pool->use_exclusive_accept && pool->workers_count > 0) {
        for (int i = 0; i < pool->workers_count; i++) {
            struct epoll_event worker_event;
            worker_event.data.fd = pool->master_socket;
            worker_event.events = EPOLLIN | EPOLLET | EPOLLEXCLUSIVE;

            int result = epoll_ctl(pool->workers[i].epoll_fd, EPOLL_CTL_ADD, pool->master_socket, &worker_event);
            if (result == -1) {
                CEPOLL_DEBUG_PRINT("Failed to add master socket to worker %d epoll (errno: %s)", i, strerror(errno));
                // Continue anyway, as the main epoll will still work
            } else {
                CEPOLL_DEBUG_PRINT("Added master socket to worker %d epoll with EPOLLEXCLUSIVE", i);
            }
        }
    }

    int ret = 0;
    // When using EPOLLEXCLUSIVE, worker threads handle accept operations directly
    // So we don't need the separate accept thread
    if (!pool->use_exclusive_accept) {
        // Start the accept thread to handle accepting new connections (for backward compatibility)
        pthread_t accept_thread;
        int accept_result = pthread_create(&accept_thread, NULL, ce_accept_thread, pool);
        if (accept_result != 0) {
            CEPOLL_DEBUG_PRINT("Failed to create accept thread");
            return -1;
        }

        while (pool->running) usleep(100 * 1000);

        CEPOLL_DEBUG_PRINT("Joining accept thread...");
        ret = pthread_join(accept_thread, NULL);
        CEPOLL_DEBUG_PRINT("Accept thread joined.");
    } else {
        // With EPOLLEXCLUSIVE, just wait for the pool to stop
        // The main thread doesn't handle accept operations - worker threads do
        while (pool->running) usleep(100 * 1000);
    }

    return ret;
}

int ce_pool_run_client(ce_pool_t *pool) {
    // Single thread approach - for backward compatibility
    struct epoll_event events[CEPOOL_MAX_EVENTS];
    CEPOLL_DEBUG_PRINT("Starting main event loop, master_socket=%d", pool->master_socket);

    if (!pool)
        return -1;

    if (_set_pool_affinity(pool))
        return -1;

    while (pool->running) {
        //CEPOLL_DEBUG_PRINT("About to call epoll_wait on epoll_fd=%d", pool->epoll_fd);
        int num_events = epoll_wait(pool->epoll_fd, events, CEPOOL_MAX_EVENTS, 1000);
        if (num_events) {
            CEPOLL_DEBUG_PRINT("epoll_wait returned %d events, errno: %s", num_events, num_events == -1 ? strerror(errno) : "success");
        }

        if (num_events == -1) {
            if (errno == EINTR) {
                // Interrupted by signal, continue
                continue;
            }
            return -1;
        }

        for (int i = 0; i < num_events; i++) {
            // Check if this is the control pipe event - if so, exit loop
            if (events[i].data.fd == pool->control_pipe[0]) {
                // Read the byte from the control pipe to clear it
                char byte;
                ssize_t result = read(pool->control_pipe[0], &byte, 1);
                (void)result; // Explicitly ignore the result
                // Set running to false to break out of the main loop
                pool->running = false;
                break; // Exit the inner loop, outer loop will check pool->running
            }

            if (events[i].data.fd == pool->master_socket) {
                // Accept new connections
                int client_socket;
                struct sockaddr_in client_addr;
                socklen_t client_len = sizeof(client_addr);

                while ((client_socket = accept(pool->master_socket, (struct sockaddr *)&client_addr, &client_len)) > 0) {
                    if (ce_make_socket_non_blocking(client_socket) == 0) {
                        // Create new connection structure
                        ce_connection_t *conn = ce_pool_add_global_connection(pool);
                        if (conn) {
                            conn->fd = client_socket;
                            conn->handler = pool->default_handler;
                            conn->close_handler = pool->default_close_handler;
                            conn->user_data = pool->default_user_data;
                            conn->addr = client_addr;
                            conn->assigned_worker_index = -1;

                            // Call handler with zero length to signal new connection
                            int result = ce_connection_handler_zero_length(pool, client_socket, conn);
                            if (result < 0) {
                                // Handler indicated error, cleanup
                                CEPOLL_DEBUG_PRINT("Handler returned error for new connection fd=%d", client_socket);
                                conn->remove_pending = true;
                                ce_release_global_connection(pool, conn);
                                continue;
                            }

                            ce_release_global_connection(pool, conn);

                            // Process the connection directly in the main thread
                            // (In single-threaded mode, we handle all connections in the main loop)
                        } else {
                            close(client_socket);
                        }
                    } else {
                        close(client_socket);
                    }
                }

                if (errno != EAGAIN && errno != EWOULDBLOCK) {
                    perror("accept");
                }
            } else { // not master_socket
                // Handle data from existing connection
                int fd = events[i].data.fd;

                ce_connection_t *conn = ce_acquire_global_connection(pool, fd);
                if (conn) {
                    // Calculate how much space is left in the buffer
                    pthread_mutex_lock(&conn->buffer_mutex);

                    // Read data in a loop for edge-triggered mode
                    while (1) {
                        size_t bytes_to_read = conn->buffer_size - conn->buffer_len;

                        // Limit the single read to prevent potential issues with very large reads
                        if (bytes_to_read > CEPOLL_MAX_READ_SIZE) {
                            bytes_to_read = CEPOLL_MAX_READ_SIZE;
                        }

                        ssize_t bytes_read = recv(fd,
                                                 (char*)conn->buffer + conn->buffer_len,
                                                 bytes_to_read, 0);

                        if (bytes_read > 0) {
                            conn->buffer_len += (size_t)bytes_read;

                            // Process the buffer for delimiters - keep buffer mutex locked to prevent race conditions
                            if (ce_read_until(pool, conn) < 0) {
                                // Handle error, maybe remove connection
                                pthread_mutex_unlock(&conn->buffer_mutex);  // Unlock before cleanup
                                epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                                conn->remove_pending = true;
                                ce_release_global_connection(pool, conn);
                                conn = NULL;
                                break;
                            }

                            if (conn->buffer_len == conn->buffer_size) {
                                if (ce_check_buffer_size(pool, conn) < 0) {
                                    // Could not expand buffer, remove connection
                                    pthread_mutex_unlock(&conn->buffer_mutex);
                                    epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                                    conn->remove_pending = true;
                                    ce_release_global_connection(pool, conn);
                                    conn = NULL;
                                    break;
                                }
                            }
                        } else if (bytes_read == 0) {
                            // Connection closed by peer
                            pthread_mutex_unlock(&conn->buffer_mutex);
                            epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                            conn->remove_pending = true;
                            ce_release_global_connection(pool, conn);
                            conn = NULL;
                            break;
                        } else {
                            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                                // No more data available right now
                                break;
                            } else {
                                // Real error occurred
                                pthread_mutex_unlock(&conn->buffer_mutex);
                                epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
                                conn->remove_pending = true;
                                ce_release_global_connection(pool, conn);
                                conn = NULL;
                                break;
                            }
                        }
                    } // while recv

                    if (conn) {
                        pthread_mutex_unlock(&conn->buffer_mutex);
                        ce_release_global_connection(pool, conn);
                    }
                } // if (conn)
            } // else not master_socket
        } // for events
    }

    return 0;
} // ce_pool_run_client()

// Helper function to find delimiter in buffer
// !(buffer_len - start_pos < delimiter_len) should be checked before call
static size_t ce_find_delimiter(const char *buffer, size_t start_pos, size_t buffer_len, const char *delimiter, size_t delimiter_len) {
    CEPOLL_DEBUG_PRINT("start_pos=%zu, buffer_len=%zu, delimiter_len=%zu", start_pos, buffer_len, delimiter_len);

    // For efficiency with large buffers, especially when delimiter is a single character
    if (delimiter_len == 1) {
        const char target = delimiter[0];
        for (size_t pos = start_pos; pos <= buffer_len - delimiter_len; pos++) {
            if (buffer[pos] == target) {
                CEPOLL_DEBUG_PRINT("Delimiter found at position %zu", pos);
                return pos;  // Return position of delimiter
            }
        }
    } else {
        // For multi-character delimiters, use optimized search
        // First, check if we can use a more efficient algorithm for small delimiters
        if (delimiter_len == 2) {
            const char first = delimiter[0];
            const char second = delimiter[1];
            for (size_t pos = start_pos; pos <= buffer_len - delimiter_len; pos++) {
                if (buffer[pos] == first && buffer[pos + 1] == second) {
                    CEPOLL_DEBUG_PRINT("Delimiter found at position %zu", pos);
                    return pos;
                }
            }
        } else {
            // For longer delimiters, use the original algorithm but with some optimizations
            const char first = delimiter[0];
            const size_t last_pos = buffer_len - delimiter_len;
            for (size_t pos = start_pos; pos <= last_pos; pos++) {
                // First check the first character to avoid expensive full comparisons
                if (buffer[pos] == first) {
                    // Now check the rest of the delimiter
                    bool found = true;
                    for (size_t i = 1; i < delimiter_len; i++) {
                        if (buffer[pos + i] != delimiter[i]) {
                            found = false;
                            break;
                        }
                    }
                    if (found) {
                        CEPOLL_DEBUG_PRINT("Delimiter found at position %zu", pos);
                        return pos;  // Return position of delimiter
                    }
                }
            }
        }
    }

    CEPOLL_DEBUG_PRINT("Delimiter not found");
    return (size_t)-1;  // Not found
}

// Implement the read_until function with delimiter matching
int ce_read_until(ce_pool_t *pool, ce_connection_t *conn) {
    const int fd = conn->fd;
    const char *delimiter = pool->delimiter;
    const size_t delimiter_len = pool->delimiter_len;
    CEPOLL_DEBUG_PRINT("ce_read_until called - fd=%d, buffer_len=%zu, delimiter_len=%zu", fd, conn->buffer_len, delimiter_len);

    // Input validation
    if (!pool || !delimiter || delimiter_len <= 0) {
        CEPOLL_DEBUG_PRINT("Invalid input parameters");
        return -1;
    }

    char *buffer = (char*)conn->buffer;
    char *current_msg = buffer;
    size_t current_msg_len; // Without delimiter

    // Process data in a loop to handle multiple delimiters in the buffer without recursion
    while (1) {
        // Check if there's enough data to potentially contain the delimiter
        if (conn->buffer_len - conn->delimiter_find_start_pos < delimiter_len) {
            break; // Not enough data to check for delimiter
        }

        // Look for delimiter in the buffer. Position is relative to buffer.
        size_t delimiter_pos = ce_find_delimiter(buffer, conn->delimiter_find_start_pos, conn->buffer_len, delimiter, delimiter_len);

        if (delimiter_pos == (size_t)-1) {
            conn->delimiter_find_start_pos = conn->buffer_len - (delimiter_len - 1);
            if (conn->buffer_len - (size_t)(current_msg - buffer) >= pool->max_message_size + pool->delimiter_len) {
                CEPOLL_DEBUG_PRINT("Skipping oversized message for fd=%d, max_message_size=%zu", fd, pool->max_message_size);
                // Prepare vars for memmove() below
                size_t new_buffer_len = pool->delimiter_len - 1;
                conn->delimiter_find_start_pos = conn->buffer_len - new_buffer_len;
                current_msg = buffer + conn->delimiter_find_start_pos;
                conn->skip_message = true;
            }
            break; // No delimiter found, exit loop
        }

        // Found the delimiter at delimiter_pos

        current_msg_len = (size_t)(buffer + delimiter_pos - current_msg);
        CEPOLL_DEBUG_PRINT("Connection fd=%d, current_msg_len=%zu", fd, current_msg_len);

        if (current_msg_len > pool->max_message_size) {
            CEPOLL_DEBUG_PRINT("Skipping oversized message len=%zu for fd=%d, max_message_size=%zu",
                               current_msg_len, fd, pool->max_message_size);
            conn->skip_message = true;
        }

        // Call the handler with the data up to (but not including) the delimiter
        if (conn->handler && !conn->skip_message) {
            CEPOLL_DEBUG_PRINT("Calling handler for fd=%d, buffer offset=%zu", fd, current_msg - buffer);

            int result = conn->handler(pool, fd, current_msg, current_msg_len, conn->user_data);
            if (result < 0) {
                // Handler indicated error
                CEPOLL_DEBUG_PRINT("Handler returned error for fd=%d", fd);
                return -1;
            }
        }
        conn->skip_message = false;

        current_msg += current_msg_len + delimiter_len;
        conn->delimiter_find_start_pos = (size_t)(current_msg - buffer);

        // Continue loop to check for more delimiters in the remaining data
        // This handles cases where multiple complete messages are in the buffer
    } // while

    size_t move_distance = (size_t)(current_msg - buffer);
    if (move_distance > 0) {
        size_t remaining_len = (size_t)(conn->buffer_len - move_distance);
        CEPOLL_DEBUG_PRINT("Moving buffer for fd=%d, distance=%zu, remaining_len=%lu", fd, move_distance, remaining_len);
        memmove(buffer, current_msg, remaining_len); // Zero len is fine too
        conn->buffer_len = remaining_len;
        conn->delimiter_find_start_pos -= move_distance;
    }

    return 0; // Processing complete
}

// Add a server socket to the event loop
int ce_pool_add_server(ce_pool_t *pool, int port, ce_read_handler_pt handler, void *user_data) {
    int server_fd;
    struct sockaddr_in address;
    int opt = 1;

    if ((server_fd = socket(AF_INET, SOCK_STREAM, 0)) == 0) {
        CEPOLL_DEBUG_PRINT("socket() failed, returned %d, errno: %s", server_fd, strerror(errno));
        return -1;
    }
    CEPOLL_DEBUG_PRINT("socket() succeeded, fd=%d", server_fd);

    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt))) {
        CEPOLL_DEBUG_PRINT("setsockopt() failed, errno: %s", strerror(errno));
        close(server_fd);
        return -1;
    }
    CEPOLL_DEBUG_PRINT("setsockopt() succeeded");

    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY;
    address.sin_port = htons((uint16_t)port);

    if (bind(server_fd, (struct sockaddr *)&address, sizeof(address)) < 0) {
        CEPOLL_DEBUG_PRINT("bind() failed on port %d, errno: %s", port, strerror(errno));
        close(server_fd);
        return -1;
    }
    CEPOLL_DEBUG_PRINT("bind() succeeded on port %d", port);

    if (listen(server_fd, 1024) < 0) {
        CEPOLL_DEBUG_PRINT("listen() failed, errno: %s", strerror(errno));
        close(server_fd);
        return -1;
    }
    CEPOLL_DEBUG_PRINT("listen() succeeded");

    if (ce_make_socket_non_blocking(server_fd) == -1) {
        CEPOLL_DEBUG_PRINT("ce_make_socket_non_blocking() failed");
        close(server_fd);
        return -1;
    }
    CEPOLL_DEBUG_PRINT("ce_make_socket_non_blocking() succeeded");

    // Set the default handler and user_data for new client connections
    pool->default_handler = handler;
    pool->default_user_data = user_data;

    // Add the server socket to the pool
    pool->master_socket = server_fd;

    CEPOLL_DEBUG_PRINT("ce_pool_add_server complete, server fd=%d", server_fd);

    return server_fd;
}

// Stop the event loop
int ce_pool_stop(ce_pool_t *pool) {
    int ret = 0;  // Assume success initially
    if (pool) {
        // Check if cleanup has already started to prevent multiple attempts
        bool expected = false;
        if (!__atomic_compare_exchange_n(&pool->cleanup_started, &expected, true, false, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
            CEPOLL_DEBUG_PRINT("ce_pool_stop: Cleanup already started, skipping");
            return 1; // Already being cleaned up (not an error, but not a complete success either)
        }

        pool->running = false;

        CEPOLL_DEBUG_PRINT("ce_pool_stop: Signaling all threads to stop");

        // Write to the control pipe to interrupt the epoll_wait call
        char byte = 1;
        ssize_t result = write(pool->control_pipe[1], &byte, 1);
        // If pipe buffer is full, that's ok - the event loop is likely already processing shutdown
        if (result == -1) {
            if (errno != EAGAIN && errno != EWOULDBLOCK) {
                CEPOLL_DEBUG_PRINT("ce_pool_stop: Failed to write to control pipe: %s", strerror(errno));
                ret = -1; // Set error code for pipe write failure
            }
        } else {
            CEPOLL_DEBUG_PRINT("ce_pool_stop: Signal byte written to control pipe");
        }

        // Stop and join worker threads if any
        if (pool->workers) {
            CEPOLL_DEBUG_PRINT("ce_pool_stop: Joining %d worker threads", pool->workers_count);

            for (int i = 0; i < pool->workers_count; i++) {
                CEPOLL_DEBUG_PRINT("ce_pool_stop: Joining worker thread %d", i);

                pthread_t current_thread_id = pool->workers[i].thread_id;
                CEPOLL_DEBUG_PRINT("Checking worker thread %d, thread_id = %lu", i, (unsigned long)current_thread_id);

                // Check if the thread ID is valid before attempting to join
                if (current_thread_id == 0) {
                    CEPOLL_DEBUG_PRINT("Worker thread %d has invalid thread_id (0), skipping", i);
                    continue;
                }

                // Additional safety: check again if thread_id was modified by another cleanup path
                if (pool->workers[i].thread_id == 0) {
                    CEPOLL_DEBUG_PRINT("Worker thread %d had its thread_id zeroed out by another cleanup path, skipping", i);
                    continue;
                }

                int join_result = pthread_join(pool->workers[i].thread_id, NULL);
                if (join_result == 0) {
                    CEPOLL_DEBUG_PRINT("Successfully joined worker thread %d", i);
                    // Only zero out thread_id if it matches what we attempted to join
                    __atomic_store_n(&pool->workers[i].thread_id, 0, __ATOMIC_SEQ_CST);
                } else {
                    CEPOLL_DEBUG_PRINT("Failed to join worker thread %d, error code: %d", i, join_result);
                    // If join fails for some reason, still zero out the thread_id to avoid attempts to join again
                    __atomic_store_n(&pool->workers[i].thread_id, 0, __ATOMIC_SEQ_CST);
                    if (ret == 0) {  // Only set error if we haven't encountered one yet
                        ret = -2; // pthread_join failure
                    }
                }
            }

            // Clean up worker-specific epoll instances and associated resources
            for (int i = 0; i < pool->workers_count; i++) {
                if (pool->workers[i].connection_fds) {
                    free(pool->workers[i].connection_fds);
                    pool->workers[i].connection_fds = NULL;
                }
                if (pool->workers[i].connections) {
                    free(pool->workers[i].connections);
                    pool->workers[i].connections = NULL;
                }
                pthread_mutex_destroy(&pool->workers[i].connections_mutex);
                close(pool->workers[i].epoll_fd);
            }

            free(pool->workers);
            pool->workers_count = 0;
            pool->workers = NULL;
        } else {
            CEPOLL_DEBUG_PRINT("ce_pool_stop: No worker threads to join");
        }

        CEPOLL_DEBUG_PRINT("ce_pool_stop: All operations completed");
    }

    return ret;
}

// Destroy the event loop and clean up resources
int ce_pool_destroy(ce_pool_t *pool) {
    if (!pool) return -1;  // Return error if pool is NULL

    // Stop the event loop
    int ret = ce_pool_stop(pool);
    if (ret != 0) {
        // If ce_pool_stop failed, we should still try to do the cleanup
        CEPOLL_DEBUG_PRINT("ce_pool_stop failed with code %d", ret);
    }

    // Close all connections
    for (size_t i = 0; i < pool->connections_count; i++) {
        ce_connection_t *conn = pool->connections[i];
        if (conn) {
            ce_delete_conn(pool, conn);
        }
    }

    // Free connections array
    free(pool->connections);

    // Close epoll
    if (close(pool->epoll_fd) == -1) {
        CEPOLL_DEBUG_PRINT("Error closing epoll fd: %s", strerror(errno));
        // Continue cleanup even if this fails
    }

    // Close the control pipe
    if (close(pool->control_pipe[0]) == -1) {
        CEPOLL_DEBUG_PRINT("Error closing control pipe[0]: %s", strerror(errno));
    }
    if (close(pool->control_pipe[1]) == -1) {
        CEPOLL_DEBUG_PRINT("Error closing control pipe[1]: %s", strerror(errno));
    }

    // Close server socket if any
    if (pool->master_socket > 0) {
        if (close(pool->master_socket) == -1) {
            CEPOLL_DEBUG_PRINT("Error closing master socket: %s", strerror(errno));
        }
    }

    // Free default delimiter if allocated
    if (pool->delimiter) {
        free(pool->delimiter);
        pool->delimiter = NULL;
        pool->delimiter_len = 0;
    }

    // Free CPU core list if allocated
    if (pool->cpu_cores_list) {
        free(pool->cpu_cores_list);
        pool->cpu_cores_list = NULL;
        pool->cpu_cores_count = 0;
    }

    // Destroy mutexes
    if (pthread_mutex_destroy(&pool->global_connections_mutex) != 0) {
        CEPOLL_DEBUG_PRINT("Error destroying global_connections_mutex");
    }
    if (pthread_mutex_destroy(&pool->accept_mutex) != 0) {
        CEPOLL_DEBUG_PRINT("Error destroying accept_mutex");
    }

    // Free the pool itself
    free(pool);

    return 0;  // Success
}

// Set CPU affinity for worker threads
int ce_pool_set_cpu_affinity(ce_pool_t *pool, int *cpu_list, int cpu_count) {
    if (!pool || !cpu_list || cpu_count <= 0) {
        return -1;
    }

    // Free any existing CPU core list
    if (pool->cpu_cores_list) {
        free(pool->cpu_cores_list);
        pool->cpu_cores_list = NULL;
    }

    // Allocate memory for the new CPU core list
    pool->cpu_cores_list = malloc((size_t)cpu_count * sizeof(int));
    if (!pool->cpu_cores_list) {
        return -1;
    }

    // Copy the CPU core list
    for (int i = 0; i < cpu_count; i++) {
        pool->cpu_cores_list[i] = cpu_list[i];
    }

    pool->cpu_cores_count = cpu_count;

    return 0;
}

// Set delimiter for the pool
int ce_pool_set_delimiter(ce_pool_t *pool, const char *delimiter, size_t delimiter_len) {
    if (!pool || !delimiter || delimiter_len == 0) {
        return -1;
    }

    // Free existing delimiter if it was allocated
    if (pool->delimiter) {
        free(pool->delimiter);
    }

    // Allocate and copy the new delimiter
    pool->delimiter = malloc(delimiter_len + 1);
    if (!pool->delimiter) {
        return -1;
    }

    memcpy(pool->delimiter, delimiter, delimiter_len);
    pool->delimiter[delimiter_len] = '\0';
    pool->delimiter_len = delimiter_len;

    return 0;
}

// Set default user data for the pool
int ce_pool_set_default_user_data(ce_pool_t *pool, void *user_data) {
    if (!pool) {
        return -1;
    }

    pool->default_user_data = user_data;
    return 0;
}

// Connect to a server
int ce_pool_connect_to_server(ce_pool_t *pool, const char *host, uint16_t port, ce_read_handler_pt handler, ce_close_handler_pt close_handler, void *user_data) {
    if (!pool || !host) {
        return -1;
    }

    // Create socket
    int client_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (client_socket < 0) {
        CEPOLL_DEBUG_PRINT("Failed to create client socket: %s", strerror(errno));
        return -1;
    }

    // Make socket non-blocking
    if (ce_make_socket_non_blocking(client_socket) < 0) {
        CEPOLL_DEBUG_PRINT("Failed to make client socket non-blocking: %s", strerror(errno));
        close(client_socket);
        return -1;
    }

    // Use getaddrinfo for hostname resolution
    struct addrinfo hints, *result, *rp;
    char port_str[16];
    int s;

    // Set up hints for getaddrinfo
    memset(&hints, 0, sizeof(struct addrinfo));
    hints.ai_family = AF_INET;    // IPv4
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = 0;
    hints.ai_protocol = 0;        // Any protocol

    // Convert port to string
    snprintf(port_str, sizeof(port_str), "%d", port);

    // Get address info for the host
    s = getaddrinfo(host, port_str, &hints, &result);
    if (s != 0) {
        CEPOLL_DEBUG_PRINT("getaddrinfo failed for host %s: %s", host, gai_strerror(s));
        close(client_socket);
        return -1;
    }

    // Try to connect to the first valid address
    int connection_result = -1;
    struct addrinfo *successful_addr = NULL;
    for (rp = result; rp != NULL; rp = rp->ai_next) {
        connection_result = connect(client_socket, rp->ai_addr, rp->ai_addrlen);
        if (connection_result == 0) {
            successful_addr = rp;  // Immediate success (unlikely for non-blocking socket)
            break;
        } else if (errno == EINPROGRESS) {
            // Connection in progress, which is expected for non-blocking socket
            // Now we need to wait for connection to complete with timeout
            struct epoll_event event;
            event.data.fd = client_socket;
            event.events = EPOLLOUT;  // Monitor for write readiness to detect connection completion

            if (epoll_ctl(pool->epoll_fd, EPOLL_CTL_ADD, client_socket, &event) < 0) {
                CEPOLL_DEBUG_PRINT("epoll_ctl failed during connection setup: %s", strerror(errno));
                continue;  // Try next address
            }

            // Wait for connection to complete with timeout (5 seconds)
            struct epoll_event events[1];
            int wait_result = epoll_wait(pool->epoll_fd, events, 1, 5000); // 5 second timeout

            // Remove from epoll regardless of outcome
            epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, client_socket, NULL);

            if (wait_result <= 0) {
                // Timeout or error
                CEPOLL_DEBUG_PRINT("Connection timeout or error for address: %s", wait_result == 0 ? "timeout" : strerror(errno));
                continue;  // Try next address
            }

            // Check if connection was successful
            int error_code = 0;
            socklen_t len = sizeof(error_code);
            if (getsockopt(client_socket, SOL_SOCKET, SO_ERROR, &error_code, &len) < 0) {
                CEPOLL_DEBUG_PRINT("getsockopt failed: %s", strerror(errno));
                continue;  // Try next address
            }

            if (error_code != 0) {
                // Connection failed
                CEPOLL_DEBUG_PRINT("Connection failed with error: %s", strerror(error_code));
                continue;  // Try next address
            }

            // Connection successful
            successful_addr = rp;
            break;
        }
        // If connection failed for another reason, try the next address
        CEPOLL_DEBUG_PRINT("connect failed for address: %s", strerror(errno));
    }

    freeaddrinfo(result);

    // If no address succeeded, return error
    if (!successful_addr) {
        CEPOLL_DEBUG_PRINT("Failed to connect to any address");
        close(client_socket);
        return -1;
    }

    if (connection_result < 0 && errno != EINPROGRESS) {
        CEPOLL_DEBUG_PRINT("Final connect failed: %s", strerror(errno));
        close(client_socket);
        return -1;
    }

    // Add to epoll
    struct epoll_event event;
    event.data.fd = client_socket;
    event.events = EPOLLIN | EPOLLET;  // Use edge-triggered mode
    if (epoll_ctl(pool->epoll_fd, EPOLL_CTL_ADD, client_socket, &event) < 0) {
        CEPOLL_DEBUG_PRINT("epoll_ctl failed: %s", strerror(errno));
        close(client_socket);
        return -1;
    }

    // Create connection structure
    ce_connection_t *conn = ce_pool_add_global_connection(pool);
    if (!conn) {
        CEPOLL_DEBUG_PRINT("Failed to add connection to global array");
        epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, client_socket, NULL);
        close(client_socket);
        return -1;
    }

    conn->fd = client_socket;
    conn->handler = handler;
    conn->close_handler = close_handler;
    conn->user_data = user_data;

    ce_release_global_connection(pool, conn);
    CEPOLL_DEBUG_PRINT("Successfully connected to server %s:%d, fd=%d", host, port, client_socket);
    return client_socket;
}

// Remove a connection from the pool
int ce_pool_remove_connection(ce_pool_t *pool, int fd) {
    if (!pool || fd < 0) {
        return -1;
    }

    // Remove from epoll
    epoll_ctl(pool->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
    
    // If we have workers, also try to remove from worker epoll instances
    if (pool->workers) {
        for (int i = 0; i < pool->workers_count; i++) {
            epoll_ctl(pool->workers[i].epoll_fd, EPOLL_CTL_DEL, fd, NULL);
            
            // Remove from worker's connection list
            pthread_mutex_lock(&pool->workers[i].connections_mutex);
            for (size_t j = 0; j < pool->workers[i].connection_count; j++) {
                if (pool->workers[i].connection_fds[j] == fd) {
                    // Shift remaining connections
                    for (size_t k = j; k < pool->workers[i].connection_count - 1; k++) {
                        pool->workers[i].connection_fds[k] = pool->workers[i].connection_fds[k + 1];
                        pool->workers[i].connections[k] = pool->workers[i].connections[k + 1];
                    }
                    pool->workers[i].connection_count--;
                    break;
                }
            }
            pthread_mutex_unlock(&pool->workers[i].connections_mutex);
        }
    }

    ce_connection_t *conn = ce_acquire_global_connection(pool, fd);
    if (conn) {
        conn->remove_pending = true;
        ce_release_global_connection(pool, conn);
    }

    return 0;
}

// Set exclusive accept mode for the server socket
int ce_pool_set_exclusive_accept(ce_pool_t *pool, bool exclusive) {
    if (!pool) {
        return -1;
    }
    
    pool->use_exclusive_accept = exclusive;
    return 0;
}

// Send data to a specific fd using the pool
int ce_pool_send(ce_pool_t *pool, int fd, const char *data, size_t len) {
    if (!pool || !data || len == 0) {
        return -1;
    }
    int ret;

    // Find the connection in the global connection array
    ce_connection_t *conn = ce_acquire_global_connection(pool, fd);

    if (!conn) {
        CEPOLL_DEBUG_PRINT("ce_pool_send: connection not found for fd=%d", fd);
        return -1;
    }

    // First, process any existing pending writes using the pool
    pthread_mutex_lock(&conn->write_mutex);
    int has_more_pending = ce_process_pending_writes(conn);

    ssize_t data_sent = 0;
    if (!has_more_pending) {
        // No pending writes, try to send directly
        ssize_t sent = send(fd, data, len, MSG_NOSIGNAL);
        if (sent > 0) {
            data_sent = sent;
        } else if (sent == 0) {
            // Connection closed by peer
            CEPOLL_DEBUG_PRINT("ce_pool_send: connection closed by peer for fd=%d", fd);
            goto ret1;
        } else if (sent < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
            // Actual error occurred
            CEPOLL_DEBUG_PRINT("ce_pool_send: error sending to fd=%d, errno: %d", fd, errno);
            goto ret1;
        }
        // If sent == -1 with EAGAIN/EWOULDBLOCK, data_sent remains 0, so all data will be queued
    }

    // If there's data remaining to be sent, add it to pending writes
    size_t data_to_send = len - (size_t)data_sent;
    if (data_to_send > 0) {
        const char *data_ptr = data + data_sent;
        if (ce_add_pending_write_with_pool(pool, conn, data_ptr, data_to_send) < 0) {
            CEPOLL_DEBUG_PRINT("ce_pool_send: failed to add pending write for fd=%d", fd);
            goto ret1;
        }

        if (data_sent > 0) {
            CEPOLL_DEBUG_PRINT("ce_pool_send: partially sent %zd bytes, added %zu bytes to pending writes for fd=%d",
                              data_sent, data_to_send, fd);
        } else {
            CEPOLL_DEBUG_PRINT("ce_pool_send: added data to pending writes for fd=%d", fd);
        }
    } else if (data_sent == (ssize_t)len) {
        // All data was sent directly
        CEPOLL_DEBUG_PRINT("ce_pool_send: sent all data directly for fd=%d", fd);
        goto ret0;
    }

    // Only set EPOLLOUT when there are pending writes to send
    if (data_to_send > 0) {
        if (conn->assigned_worker_index >= 0 && conn->assigned_worker_index < pool->workers_count) {
            ce_worker_context_t *ctx = &pool->workers[conn->assigned_worker_index];

            struct epoll_event ev;
            ev.events = EPOLLIN | EPOLLOUT | EPOLLET;  // Add EPOLLOUT to listen for writable events
            ev.data.fd = fd;
            if (epoll_ctl(ctx->epoll_fd, EPOLL_CTL_MOD, fd, &ev) == 0) {
                conn->write_pending = 1;
            } else {
                CEPOLL_DEBUG_PRINT("ce_pool_send: failed to update epoll event for fd=%d, errno: %s",
                                  fd, strerror(errno));
                goto ret1;
            }
        }
    }

ret0:
    ret = 0;

release_ret:
	pthread_mutex_unlock(&conn->write_mutex);
    ce_release_global_connection(pool, conn);
    return ret;

ret1:
    ret = -1;
    goto release_ret;
}

// Convenience function to send a string
int ce_pool_send_str(ce_pool_t *pool, int fd, const char *str) {
    if (!str) {
        return -1;
    }
    return ce_pool_send(pool, fd, str, strlen(str));
}

// Get statistics for the pool
int ce_pool_stats(ce_pool_t *pool, ce_stats_t *stats) {
    if (!pool || !stats) {
        return -1;
    }

    // Initialize all fields to 0
    memset(stats, 0, sizeof(ce_stats_t));

    #ifdef CE_ATOMIC
        stats->memory_allocation_failures = ce_atomic_load(&pool->memory_allocation_failures);
    #else
        stats->memory_allocation_failures = pool->memory_allocation_failures;
    #endif
    stats->connections_count = pool->connections_count;

    // To count pending writes, we need to iterate through all connections
    // This requires locking to be thread-safe
    stats->pending_write_count = 0;
    pthread_mutex_lock(&pool->global_connections_mutex);
    for (size_t i = 0; i < pool->connections_count; i++) {
        if (pool->connections[i]) {
            pthread_mutex_lock(&pool->connections[i]->write_mutex);
            ce_pending_write_t *current = pool->connections[i]->pending_writes_head;
            while (current) {
                stats->pending_write_count++;
                current = current->next;
            }
            pthread_mutex_unlock(&pool->connections[i]->write_mutex);
        }
    }
    pthread_mutex_unlock(&pool->global_connections_mutex);

    return 0; // Success
}

// Get statistics
void ce_get_stats(size_t *current_connections, size_t *total_connected, size_t *total_disconnected) {
    // Placeholder implementation returning 0 for all stats
    if (current_connections) {
        *current_connections = 0;
    }
    if (total_connected) {
        *total_connected = 0;
    }
    if (total_disconnected) {
        *total_disconnected = 0;
    }
}
