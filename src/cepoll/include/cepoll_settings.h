// src/cepoll/include/cepoll_settings.h
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#ifndef CEPOLL_SETTINGS_H
#define CEPOLL_SETTINGS_H

#ifdef __cplusplus
extern "C" {
#endif

/*
 * cepoll_settings.h
 *
 * This header file contains all configuration settings and constants
 * for the cepoll implementation. These settings control various aspects
 * of the epoll-based event loop behavior.
 */

/* 
 * Maximum number of events to process in a single epoll_wait() call.
 * This affects memory usage and event processing efficiency.
 * Higher values may improve performance for high-concurrency scenarios.
 * Default: 64 events
 */
#define CEPOOL_MAX_EVENTS 64

/* 
 * Maximum number of worker threads that can be created for handling connections.
 * This limits the level of concurrency for connection processing.
 * Default: 16 threads
 */
#define CEPOOL_MAX_WORKERS 16

/* 
 * Default buffer size for each connection buffer.
 * This is the initial size allocated for each connection's receive buffer.
 * Buffers can be dynamically resized as needed up to MAX_BUFFER_SIZE.
 * Default: 8KB
 */
#define CEPOOL_BUFFER_SIZE 8192

/* 
 * Maximum size for a single read operation to prevent issues with very large reads.
 * This limits how much data is read in a single recv() call to prevent potential
 * issues with large data transfers.
 * Default: 64KB
 */
#define CEPOLL_MAX_READ_SIZE (64 * 1024)

/* 
 * Number of accepted connections after which to reorder accept events.
 * This helps with fair distribution of connections among worker threads.
 * Similar to nginx implementation.
 * Default: 16 connections
 */
#define CEPOLL_REORDER_ACCEPT_EVENTS_INTERVAL 16

/* 
 * Initial capacity for the pending write structures pool.
 * Default: 128 items per connection
 */
#define CEPOLL_PENDING_WRITE_POOL_INIT_CAPACITY 128

#ifdef __cplusplus
}
#endif

#endif /* CEPOLL_SETTINGS_H */
