// src/stats.cpp
// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2025, info@skbuff.ru, skbuff.ru
#include "stats.hpp"

namespace muRPC {

StatsSnapshot StatsSnapshot::capture(const GlobalStats& gstats) {
    StatsSnapshot snapshot;

    // Capture global stats
    snapshot.current_connections = gstats.current_connections.load();
    snapshot.total_connected = gstats.total_connected.load();
    snapshot.total_disconnected = gstats.total_disconnected.load();

    return snapshot;
}

void GlobalStats::reset() {
    GlobalStats& gstats = get_global_stats();

    //No! gstats.current_connections.store(0);
    gstats.total_connected.store(0);
    gstats.total_disconnected.store(0);
}

} // namespace muRPC
