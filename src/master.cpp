#define _WINSOCK_DEPRECATED_NO_WARNINGS
#define NOMINMAX
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0A00
#endif

#include <winsock2.h>
#include <ws2tcpip.h>
#include "httplib.h"
#include <windows.h>
#include "nlohmann/json.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <iomanip>
#include <iostream>
#include <queue>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#ifdef _MSC_VER
#pragma comment(lib, "ws2_32.lib")
#endif

using json = nlohmann::json;

typedef struct MYSQL MYSQL;
typedef struct MYSQL_RES MYSQL_RES;
typedef char** MYSQL_ROW;

typedef MYSQL* (*pfn_mysql_init)(MYSQL*);
typedef MYSQL* (*pfn_mysql_real_connect)(MYSQL*, const char*, const char*, const char*,
                                         const char*, unsigned int, const char*, unsigned long);
typedef int (*pfn_mysql_query)(MYSQL*, const char*);
typedef void (*pfn_mysql_close)(MYSQL*);
typedef const char* (*pfn_mysql_error)(MYSQL*);
typedef MYSQL_RES* (*pfn_mysql_store_result)(MYSQL*);
typedef MYSQL_ROW (*pfn_mysql_fetch_row)(MYSQL_RES*);
typedef void (*pfn_mysql_free_result)(MYSQL_RES*);
typedef unsigned int (*pfn_mysql_num_fields)(MYSQL_RES*);

struct Workload {
    int id;
    int reqCpu;
    int reqRamMb;
    int ipcDependencyId;
    int durationSec = 5;

    bool operator<(const Workload& other) const {
        return (this->reqCpu + (this->reqRamMb / 64)) < (other.reqCpu + (other.reqRamMb / 64));
    }
};

struct ActiveTask {
    int wlId = 0;
    DWORD pid = 0;
    int reqCpu = 0;
    int reqRamMb = 0;
};

struct WorkerNode {
    int id;
    int port;
    int totalCpu;
    int totalRamMb;
    int freeCpu;
    int freeRamMb;
    int activeWlId = 0;
    DWORD activeChildPid = 0;
    std::vector<ActiveTask> activeTasks;
    unsigned long completedCount = 0;
    unsigned long rejectedCount = 0;
    double cumulativeRttMs = 0.0;
    SOCKET persistentSock = INVALID_SOCKET;
    bool connected = false;
};

struct AuditLogEntry {
    long long logId = 0;
    int workloadId = 0;
    int depWorkloadId = 0;
    int nodeId = 0;
    int reqCpu = 0;
    int reqRamMb = 0;
    double rttMs = 0.0;
    std::string stage;
    std::string status;
    std::string workerReply;
    std::string createdAt;
};

struct ClusterSharedState {
    std::priority_queue<Workload>* pq;
    std::vector<WorkerNode>* cluster;
    std::vector<std::pair<int, int>>* placementHistory;
};

struct TaskExecArg {
    ClusterSharedState* state;
    size_t workerIndex;
    Workload wl;
    int workerId;
    int workerPort;
};

struct HttpThreadArg {
    ClusterSharedState* state;
    httplib::Server* server;
};

struct LockGuardCS {
    CRITICAL_SECTION* cs;
    explicit LockGuardCS(CRITICAL_SECTION* c) : cs(c) { EnterCriticalSection(cs); }
    ~LockGuardCS() { LeaveCriticalSection(cs); }
    LockGuardCS(const LockGuardCS&) = delete;
    LockGuardCS& operator=(const LockGuardCS&) = delete;
};

struct HostTelemetry {
    DWORD logicalCpus = 1;
    double cpuBusyPct = 0.0;
    unsigned long long totalPhysMb = 0;
    unsigned long long availPhysMb = 0;
    DWORD memLoadPct = 0;
};

struct ClusterMetricsSummary {
    int totalCpu = 0;
    int freeCpu = 0;
    int usedCpu = 0;
    int totalRamMb = 0;
    int freeRamMb = 0;
    int usedRamMb = 0;
    int strandedCpu = 0;
    int strandedRamMb = 0;
    double fragmentationIndex = 0.0;
};

struct ShadowActiveRun {
    size_t nodeIdx = 0;
    int wlId = 0;
    int reqCpu = 0;
    int reqRamMb = 0;
    std::chrono::steady_clock::time_point endTime;
};

struct RoundRobinShadowState {
    std::vector<WorkerNode> cluster;
    std::deque<Workload> pending;
    std::vector<ShadowActiveRun> activeRuns;
    std::vector<std::pair<int, int>> placementHistory;
    size_t cursor = 0;
    unsigned long completedCount = 0;
    unsigned long rejectedCount = 0;
    unsigned long long metricSamples = 0;
    double sumBfdFrag = 0.0;
    double sumRrFrag = 0.0;
    double peakBfdFrag = 0.0;
    double peakRrFrag = 0.0;
    int peakBfdStrandedRamMb = 0;
    int peakRrStrandedRamMb = 0;
    unsigned long bfdDepCount = 0;
    unsigned long long bfdHopSum = 0;
    unsigned long rrDepCount = 0;
    unsigned long long rrHopSum = 0;
};

const int ADJACENCY_MATRIX[3][3] = {
    {0, 1, 2},
    {1, 0, 1},
    {2, 1, 0}
};

namespace {

constexpr size_t kLogRingCapacity = 50;

CRITICAL_SECTION gStateCs;
CONDITION_VARIABLE gWorkCv;
std::atomic<bool> gRunning{true};
std::atomic<int> gNextWorkloadId{1001};
std::atomic<long long> gNextMemLogId{1};
std::deque<AuditLogEntry> gLogRingBuffer;
RoundRobinShadowState gRrShadow;
std::vector<HANDLE> gTaskThreads;

HMODULE gMySqlDll = nullptr;
MYSQL* gMySqlConn = nullptr;
bool gDbReady = false;
pfn_mysql_init fn_mysql_init = nullptr;
pfn_mysql_real_connect fn_mysql_real_connect = nullptr;
pfn_mysql_query fn_mysql_query = nullptr;
pfn_mysql_close fn_mysql_close = nullptr;
pfn_mysql_error fn_mysql_error = nullptr;
pfn_mysql_store_result fn_mysql_store_result = nullptr;
pfn_mysql_fetch_row fn_mysql_fetch_row = nullptr;
pfn_mysql_free_result fn_mysql_free_result = nullptr;
pfn_mysql_num_fields fn_mysql_num_fields = nullptr;

std::string currentTimestampStr() {
    SYSTEMTIME st{};
    GetLocalTime(&st);
    char buf[32] = {0};
    std::snprintf(buf, sizeof(buf), "%04u-%02u-%02u %02u:%02u:%02u",
                  st.wYear, st.wMonth, st.wDay, st.wHour, st.wMinute, st.wSecond);
    return std::string(buf);
}

ULONGLONG fileTimeToULL(const FILETIME& ft) {
    return (static_cast<ULONGLONG>(ft.dwHighDateTime) << 32) | static_cast<ULONGLONG>(ft.dwLowDateTime);
}

typedef BOOL(WINAPI* pfn_GetSystemTimes)(LPFILETIME, LPFILETIME, LPFILETIME);

HostTelemetry queryLiveHostTelemetry() {
    HostTelemetry t{};

    SYSTEM_INFO sysInfo{};
    GetSystemInfo(&sysInfo);
    t.logicalCpus = (sysInfo.dwNumberOfProcessors > 0) ? sysInfo.dwNumberOfProcessors : 1;

    MEMORYSTATUSEX memStatus{};
    memStatus.dwLength = sizeof(memStatus);
    if (GlobalMemoryStatusEx(&memStatus)) {
        t.totalPhysMb = static_cast<unsigned long long>(memStatus.ullTotalPhys / (1024ULL * 1024ULL));
        t.availPhysMb = static_cast<unsigned long long>(memStatus.ullAvailPhys / (1024ULL * 1024ULL));
        t.memLoadPct = memStatus.dwMemoryLoad;
    }

    HMODULE hKernel = GetModuleHandleA("kernel32.dll");
    pfn_GetSystemTimes fnGetSysTimes = hKernel
        ? reinterpret_cast<pfn_GetSystemTimes>(GetProcAddress(hKernel, "GetSystemTimes"))
        : nullptr;

    if (fnGetSysTimes) {
        FILETIME idle1{}, kernel1{}, user1{};
        FILETIME idle2{}, kernel2{}, user2{};
        if (fnGetSysTimes(&idle1, &kernel1, &user1)) {
            Sleep(80);
            if (fnGetSysTimes(&idle2, &kernel2, &user2)) {
                ULONGLONG idleDiff = fileTimeToULL(idle2) - fileTimeToULL(idle1);
                ULONGLONG kernDiff = fileTimeToULL(kernel2) - fileTimeToULL(kernel1);
                ULONGLONG userDiff = fileTimeToULL(user2) - fileTimeToULL(user1);
                ULONGLONG totalDiff = kernDiff + userDiff;
                if (totalDiff > 0 && totalDiff >= idleDiff) {
                    t.cpuBusyPct = 100.0 * static_cast<double>(totalDiff - idleDiff) / static_cast<double>(totalDiff);
                }
            }
        }
    } else {
        t.cpuBusyPct = static_cast<double>(t.memLoadPct);
    }

    return t;
}

std::vector<WorkerNode> buildClusterFromRealLaptop(const HostTelemetry& host) {
    unsigned long long poolRamMb = (host.availPhysMb > 512ULL) ? (host.availPhysMb / 2ULL) : 256ULL;
    if (poolRamMb > 4096ULL) poolRamMb = 4096ULL;

    int w1Ram = static_cast<int>(poolRamMb / 4ULL);
    int w2Ram = static_cast<int>(poolRamMb / 4ULL);
    int w3Ram = static_cast<int>(poolRamMb - static_cast<unsigned long long>(w1Ram + w2Ram));
    if (w1Ram < 64) w1Ram = 64;
    if (w2Ram < 64) w2Ram = 64;
    if (w3Ram < 128) w3Ram = 128;

    int totalLogical = static_cast<int>(host.logicalCpus);
    int w1Cpu = std::max(1, totalLogical / 4);
    int w2Cpu = std::max(1, totalLogical / 4);
    int w3Cpu = std::max(2, totalLogical - (w1Cpu + w2Cpu));

    return {
        {1, 9001, w1Cpu, w1Ram, w1Cpu, w1Ram},
        {2, 9002, w2Cpu, w2Ram, w2Cpu, w2Ram},
        {3, 9003, w3Cpu, w3Ram, w3Cpu, w3Ram}
    };
}

bool ensureAllocationLogsTable() {
    if (!gMySqlConn || !fn_mysql_query) return false;
    const char* createSql =
        "CREATE TABLE IF NOT EXISTS allocation_logs ("
        "  log_id INT AUTO_INCREMENT PRIMARY KEY,"
        "  workload_id INT NOT NULL,"
        "  dep_workload_id INT NOT NULL DEFAULT 0,"
        "  node_id INT NOT NULL,"
        "  req_cpu INT NOT NULL,"
        "  req_ram INT NOT NULL,"
        "  rtt_ms DOUBLE NOT NULL DEFAULT 0.0,"
        "  stage VARCHAR(32) NOT NULL,"
        "  status VARCHAR(32) NOT NULL,"
        "  worker_reply VARCHAR(255) NOT NULL,"
        "  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP"
        ")";
    if (fn_mysql_query(gMySqlConn, createSql) != 0) {
        std::cerr << "[DBMS] Failed to ensure allocation_logs table: "
                  << (fn_mysql_error ? fn_mysql_error(gMySqlConn) : "query error") << "\n";
        return false;
    }
    return true;
}

bool loadMySqlRuntime() {
    SetDllDirectoryA("C:\\wamp64\\bin\\mysql\\mysql8.3.0\\bin");

    const char* candidatePaths[] = {
        "libmysql.dll",
        "C:\\wamp64\\bin\\mysql\\mysql8.3.0\\lib\\libmysql.dll",
        "C:\\Program Files\\bin\\libmysql.dll",
        "C:\\Program Files\\MySQL\\MySQL Workbench 8.0 CE\\swb\\router\\lib\\libmysql.dll",
        "C:\\Program Files\\MySQL\\MySQL Server 8.0\\lib\\libmysql.dll",
        "C:\\wamp64\\bin\\mysql\\mysql8.3.0\\bin\\libmysql.dll"
    };

    for (const char* path : candidatePaths) {
        gMySqlDll = LoadLibraryA(path);
        if (gMySqlDll) {
            std::cout << "[DBMS] Loaded DLL: " << path << "\n";
            break;
        }
    }

    if (!gMySqlDll) {
        std::cout << "[DBMS] libmysql.dll not loaded (GetLastError=" << GetLastError()
                  << "); running in memory-only mode.\n";
        return false;
    }

    fn_mysql_init = reinterpret_cast<pfn_mysql_init>(GetProcAddress(gMySqlDll, "mysql_init"));
    fn_mysql_real_connect = reinterpret_cast<pfn_mysql_real_connect>(GetProcAddress(gMySqlDll, "mysql_real_connect"));
    fn_mysql_query = reinterpret_cast<pfn_mysql_query>(GetProcAddress(gMySqlDll, "mysql_query"));
    fn_mysql_close = reinterpret_cast<pfn_mysql_close>(GetProcAddress(gMySqlDll, "mysql_close"));
    fn_mysql_error = reinterpret_cast<pfn_mysql_error>(GetProcAddress(gMySqlDll, "mysql_error"));
    fn_mysql_store_result = reinterpret_cast<pfn_mysql_store_result>(GetProcAddress(gMySqlDll, "mysql_store_result"));
    fn_mysql_fetch_row = reinterpret_cast<pfn_mysql_fetch_row>(GetProcAddress(gMySqlDll, "mysql_fetch_row"));
    fn_mysql_free_result = reinterpret_cast<pfn_mysql_free_result>(GetProcAddress(gMySqlDll, "mysql_free_result"));
    fn_mysql_num_fields = reinterpret_cast<pfn_mysql_num_fields>(GetProcAddress(gMySqlDll, "mysql_num_fields"));

    if (!fn_mysql_init || !fn_mysql_real_connect || !fn_mysql_query || !fn_mysql_close || !fn_mysql_error) {
        std::cerr << "[DBMS] Failed to resolve MySQL symbols (check x86 vs x64 match).\n";
        FreeLibrary(gMySqlDll);
        gMySqlDll = nullptr;
        return false;
    }

    gMySqlConn = fn_mysql_init(nullptr);
    if (!gMySqlConn) return false;

    const char* dbUser = "root";
    const char* dbPass = "";
    const char* dbName = "resource_db";

    if (!fn_mysql_real_connect(gMySqlConn, "127.0.0.1", dbUser, dbPass, dbName, 3306, nullptr, 0)) {
        std::cerr << "[DBMS] MySQL connection skipped ("
                  << fn_mysql_error(gMySqlConn)
                  << ") -> memory-only mode.\n";
        fn_mysql_close(gMySqlConn);
        gMySqlConn = nullptr;
        return false;
    }

    if (!ensureAllocationLogsTable()) {
        fn_mysql_close(gMySqlConn);
        gMySqlConn = nullptr;
        return false;
    }

    gDbReady = true;
    std::cout << "[DBMS] Connected to MySQL database '" << dbName << "'.\n";
    return true;
}

void closeMySqlRuntime() {
    if (gMySqlConn && fn_mysql_close) {
        fn_mysql_close(gMySqlConn);
        gMySqlConn = nullptr;
    }
    if (gMySqlDll) {
        FreeLibrary(gMySqlDll);
        gMySqlDll = nullptr;
    }
    gDbReady = false;
}

std::string escapeSql(const std::string& s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
        if (c == '\'' || c == '\\') out.push_back('\\');
        if (c != '\r' && c != '\n') out.push_back(c);
    }
    return out;
}

void pushRingLogLocked(int wlId, int depWlId, int nodeId, int reqCpu, int reqRamMb,
                       double rttMs, const std::string& stage, const std::string& status,
                       const std::string& reply) {
    AuditLogEntry entry;
    entry.logId = gNextMemLogId.fetch_add(1);
    entry.workloadId = wlId;
    entry.depWorkloadId = depWlId;
    entry.nodeId = nodeId;
    entry.reqCpu = reqCpu;
    entry.reqRamMb = reqRamMb;
    entry.rttMs = rttMs;
    entry.stage = stage;
    entry.status = status;
    entry.workerReply = reply;
    entry.createdAt = currentTimestampStr();

    gLogRingBuffer.push_back(std::move(entry));
    while (gLogRingBuffer.size() > kLogRingCapacity) {
        gLogRingBuffer.pop_front();
    }
}

void logAllocationTxLocked(int wlId, int depWlId, int nodeId, int reqCpu, int reqRamMb,
                           double rttMs, const std::string& stage, const std::string& status,
                           const std::string& reply) {
    pushRingLogLocked(wlId, depWlId, nodeId, reqCpu, reqRamMb, rttMs, stage, status, reply);

    if (!gDbReady || !gMySqlConn || !fn_mysql_query) return;

    if (fn_mysql_query(gMySqlConn, "START TRANSACTION") != 0) {
        std::cerr << "\n[DBMS TX] START TRANSACTION failed for WL " << wlId << ": "
                  << (fn_mysql_error ? fn_mysql_error(gMySqlConn) : "unknown") << "\n> ";
        std::cerr.flush();
        return;
    }

    std::ostringstream sql;
    sql << "INSERT INTO allocation_logs "
        << "(workload_id, dep_workload_id, node_id, req_cpu, req_ram, rtt_ms, stage, status, worker_reply) VALUES ("
        << wlId << ", "
        << depWlId << ", "
        << nodeId << ", "
        << reqCpu << ", "
        << reqRamMb << ", "
        << std::fixed << std::setprecision(3) << rttMs << ", '"
        << escapeSql(stage) << "', '"
        << escapeSql(status) << "', '"
        << escapeSql(reply) << "')";

    if (fn_mysql_query(gMySqlConn, sql.str().c_str()) != 0) {
        std::string errMsg = fn_mysql_error ? fn_mysql_error(gMySqlConn) : "insert failed";
        fn_mysql_query(gMySqlConn, "ROLLBACK");
        std::cerr << "\n[DBMS TX] ROLLBACK on WL " << wlId << " (" << stage << "/" << status
                  << "): " << errMsg << "\n> ";
        std::cerr.flush();
        return;
    }

    if (fn_mysql_query(gMySqlConn, "COMMIT") != 0) {
        std::string errMsg = fn_mysql_error ? fn_mysql_error(gMySqlConn) : "commit failed";
        fn_mysql_query(gMySqlConn, "ROLLBACK");
        std::cerr << "\n[DBMS TX] COMMIT failed -> ROLLBACK on WL " << wlId << ": "
                  << errMsg << "\n> ";
        std::cerr.flush();
    }
}

int findNodeOfWorkloadLocked(int targetWlId, const std::vector<std::pair<int, int>>& placementHistory) {
    for (const auto& entry : placementHistory) {
        if (entry.first == targetWlId) return entry.second;
    }
    return -1;
}

int findClusterIndexByIdLocked(const std::vector<WorkerNode>& cluster, int nodeId) {
    for (size_t i = 0; i < cluster.size(); ++i) {
        if (cluster[i].id == nodeId) return static_cast<int>(i);
    }
    return -1;
}

void syncWorkerHeadAliasesLocked(WorkerNode& node) {
    if (node.activeTasks.empty()) {
        node.activeWlId = 0;
        node.activeChildPid = 0;
    } else {
        node.activeWlId = node.activeTasks.front().wlId;
        node.activeChildPid = 0;
        for (const auto& t : node.activeTasks) {
            if (t.pid > 0) {
                node.activeChildPid = t.pid;
                break;
            }
        }
    }
}

int selectBestNodeIndexLocked(const Workload& wl,
                              const std::vector<WorkerNode>& cluster,
                              const std::vector<std::pair<int, int>>& placementHistory,
                              bool allowFallback = true) {
    int bestNodeIndex = -1;
    long long minRemainingCapacity = 100000000000LL;

    int requiredNodeId = -1;
    int parentClusterIdx = -1;

    if (wl.ipcDependencyId > 0) {
        int parentNodeId = findNodeOfWorkloadLocked(wl.ipcDependencyId, placementHistory);
        if (parentNodeId != -1) {
            requiredNodeId = parentNodeId;
            parentClusterIdx = findClusterIndexByIdLocked(cluster, parentNodeId);
        }
    }

    for (size_t i = 0; i < cluster.size(); ++i) {
        if (!cluster[i].connected) continue;

        if (requiredNodeId != -1 && cluster[i].id != requiredNodeId) {
            if (parentClusterIdx >= 0 && parentClusterIdx < 3 && i < 3) {
                if (ADJACENCY_MATRIX[parentClusterIdx][i] > 1) {
                    continue;
                }
            }
        }

        if (cluster[i].freeCpu >= wl.reqCpu && cluster[i].freeRamMb >= wl.reqRamMb) {
            long long remCpu = static_cast<long long>(cluster[i].freeCpu - wl.reqCpu);
            long long remRam = static_cast<long long>(cluster[i].freeRamMb - wl.reqRamMb);
            long long leftoverScore = remCpu * 64LL + remRam;

            if (requiredNodeId != -1 && cluster[i].id == requiredNodeId) {
                leftoverScore -= 1;
            }

            if (leftoverScore < minRemainingCapacity) {
                minRemainingCapacity = leftoverScore;
                bestNodeIndex = static_cast<int>(i);
            }
        }
    }

    if (bestNodeIndex == -1 && requiredNodeId != -1 && allowFallback) {
        return selectBestNodeIndexLocked(wl, cluster, placementHistory, false);
    }

    return bestNodeIndex;
}

bool anyNodeCanFitLocked(const Workload& wl, const std::vector<WorkerNode>& cluster) {
    for (const auto& n : cluster) {
        if (n.connected && n.freeCpu >= wl.reqCpu && n.freeRamMb >= wl.reqRamMb) {
            return true;
        }
    }
    return false;
}

bool exceedsTotalClusterCapacityLocked(const Workload& wl, const std::vector<WorkerNode>& cluster) {
    for (const auto& n : cluster) {
        if (n.connected && n.totalCpu >= wl.reqCpu && n.totalRamMb >= wl.reqRamMb) {
            return false;
        }
    }
    return true;
}

bool sendAll(SOCKET sock, const std::string& data) {
    size_t totalSent = 0;
    while (totalSent < data.size()) {
        int sent = send(sock, data.c_str() + totalSent, static_cast<int>(data.size() - totalSent), 0);
        if (sent == SOCKET_ERROR) return false;
        totalSent += static_cast<size_t>(sent);
    }
    return true;
}

std::string recvLine(SOCKET sock) {
    std::string line;
    char ch = '\0';
    while (true) {
        int n = recv(sock, &ch, 1, 0);
        if (n <= 0) return "";
        if (ch == '\n') break;
        if (ch != '\r') line.push_back(ch);
    }
    return line;
}

DWORD parsePidFromReply(const std::string& reply) {
    std::string key = "|PID=";
    size_t pos = reply.find(key);
    if (pos == std::string::npos) return 0;
    pos += key.size();
    size_t end = reply.find('|', pos);
    std::string val = (end == std::string::npos) ? reply.substr(pos) : reply.substr(pos, end - pos);
    return static_cast<DWORD>(std::strtoul(val.c_str(), nullptr, 10));
}

bool tryConnectLoopback(int port, SOCKET& outSock) {
    outSock = INVALID_SOCKET;
    SOCKET sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
    if (sock == INVALID_SOCKET) return false;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    addr.sin_port = htons(static_cast<u_short>(port));

    if (connect(sock, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == SOCKET_ERROR) {
        closesocket(sock);
        return false;
    }

    outSock = sock;
    return true;
}

bool connectWorker(WorkerNode& node) {
    if (node.connected && node.persistentSock != INVALID_SOCKET) return true;

    SOCKET sock = INVALID_SOCKET;
    if (!tryConnectLoopback(node.port, sock)) {
        node.connected = false;
        node.persistentSock = INVALID_SOCKET;
        return false;
    }

    node.persistentSock = sock;
    node.connected = true;
    return true;
}

void printClusterStatusLocked(const HostTelemetry& liveHost,
                              const std::vector<WorkerNode>& cluster,
                              size_t queuedCount) {
    int totalCpuAll = 0, usedCpuAll = 0;
    int totalRamAll = 0, usedRamAll = 0;

    std::cout << "\n--- Live Host (" << liveHost.logicalCpus << " CPUs, Busy: "
              << std::fixed << std::setprecision(1) << liveHost.cpuBusyPct
              << "%, Host RAM Free: " << liveHost.availPhysMb << "/" << liveHost.totalPhysMb
              << " MB | Queued: " << queuedCount << ") ---\n";

    for (const auto& n : cluster) {
        int usedCpu = n.totalCpu - n.freeCpu;
        int usedRam = n.totalRamMb - n.freeRamMb;
        totalCpuAll += n.totalCpu;
        usedCpuAll += usedCpu;
        totalRamAll += n.totalRamMb;
        usedRamAll += usedRam;

        double avgRtt = (n.completedCount > 0) ? (n.cumulativeRttMs / n.completedCount) : 0.0;
        std::cout << "Worker " << n.id << " (:" << n.port << ") ["
                  << (n.connected ? "ONLINE" : "OFFLINE") << "] "
                  << "CPU: " << usedCpu << "/" << n.totalCpu << " (" << n.freeCpu << " free) | "
                  << "RAM: " << usedRam << "/" << n.totalRamMb << " MB (" << n.freeRamMb << " free) | "
                  << "Active=" << n.activeTasks.size();
        if (!n.activeTasks.empty()) {
            std::cout << " [";
            for (size_t k = 0; k < n.activeTasks.size(); ++k) {
                if (k > 0) std::cout << ", ";
                std::cout << "WL=" << n.activeTasks[k].wlId << "(PID=" << n.activeTasks[k].pid << ")";
            }
            std::cout << "]";
        }
        std::cout << " | Done=" << n.completedCount << " | AvgRTT=" << std::setprecision(1) << avgRtt << "ms\n";
    }

    double cpuUtil = (totalCpuAll > 0) ? (100.0 * usedCpuAll / totalCpuAll) : 0.0;
    double ramUtil = (totalRamAll > 0) ? (100.0 * usedRamAll / totalRamAll) : 0.0;
    std::cout << "Pool Utilization -> CPU: " << std::setprecision(1) << cpuUtil
              << "% (" << usedCpuAll << "/" << totalCpuAll << ") | RAM: " << ramUtil
              << "% (" << usedRamAll << "/" << totalRamAll << " MB)\n";
    std::cout << "-----------------------------------------------------------------------\n";
}

ClusterMetricsSummary computeClusterMetricsLocked(const std::vector<WorkerNode>& nodes,
                                                  const Workload* headWorkload) {
    ClusterMetricsSummary m{};
    int maxNodeFreeCpu = 0;
    int maxNodeFreeRamMb = 0;

    for (const auto& n : nodes) {
        if (!n.connected) continue;
        int nUsedCpu = n.totalCpu - n.freeCpu;
        int nUsedRam = n.totalRamMb - n.freeRamMb;

        m.totalCpu += n.totalCpu;
        m.freeCpu += n.freeCpu;
        m.usedCpu += nUsedCpu;
        m.totalRamMb += n.totalRamMb;
        m.freeRamMb += n.freeRamMb;
        m.usedRamMb += nUsedRam;

        if (n.freeCpu > maxNodeFreeCpu) maxNodeFreeCpu = n.freeCpu;
        if (n.freeRamMb > maxNodeFreeRamMb) maxNodeFreeRamMb = n.freeRamMb;

        // Dimensionally stranded capacity: one resource is exhausted while the other remains unusable.
        if (n.freeCpu == 0 && n.freeRamMb > 0) {
            m.strandedRamMb += n.freeRamMb;
        } else if (n.freeRamMb == 0 && n.freeCpu > 0) {
            m.strandedCpu += n.freeCpu;
        }
    }

    if (headWorkload != nullptr) {
        for (const auto& n : nodes) {
            if (!n.connected) continue;
            bool alreadyDimensionallyStranded = (n.freeCpu == 0 || n.freeRamMb == 0);
            if (!alreadyDimensionallyStranded &&
                (n.freeCpu < headWorkload->reqCpu || n.freeRamMb < headWorkload->reqRamMb)) {
                m.strandedCpu += n.freeCpu;
                m.strandedRamMb += n.freeRamMb;
            }
        }
    }

    double ramFrag = (m.freeRamMb > 0)
        ? (1.0 - static_cast<double>(maxNodeFreeRamMb) / static_cast<double>(m.freeRamMb))
        : 0.0;
    double cpuFrag = (m.freeCpu > 0)
        ? (1.0 - static_cast<double>(maxNodeFreeCpu) / static_cast<double>(m.freeCpu))
        : 0.0;
    m.fragmentationIndex = 0.5 * (ramFrag + cpuFrag);
    if (m.fragmentationIndex < 0.0) m.fragmentationIndex = 0.0;
    if (m.fragmentationIndex > 1.0) m.fragmentationIndex = 1.0;
    return m;
}

void recordIpcHopLocked(const Workload& wl,
                        size_t chosenIdx,
                        const std::vector<WorkerNode>& nodes,
                        const std::vector<std::pair<int, int>>& history,
                        unsigned long& depCount,
                        unsigned long long& hopSum) {
    if (wl.ipcDependencyId <= 0) return;
    int parentNodeId = findNodeOfWorkloadLocked(wl.ipcDependencyId, history);
    int parentIdx = (parentNodeId != -1) ? findClusterIndexByIdLocked(nodes, parentNodeId) : -1;
    if (parentIdx >= 0 && parentIdx < 3 && chosenIdx < 3) {
        depCount++;
        hopSum += static_cast<unsigned long long>(ADJACENCY_MATRIX[parentIdx][chosenIdx]);
    }
}

void stepRoundRobinShadowLocked(const std::vector<WorkerNode>& liveCluster) {
    if (gRrShadow.cluster.size() != liveCluster.size()) {
        gRrShadow.cluster = liveCluster;
        for (auto& n : gRrShadow.cluster) {
            n.freeCpu = n.totalCpu;
            n.freeRamMb = n.totalRamMb;
            n.activeWlId = 0;
            n.activeChildPid = 0;
            n.activeTasks.clear();
            n.completedCount = 0;
            n.rejectedCount = 0;
            n.cumulativeRttMs = 0.0;
            n.persistentSock = INVALID_SOCKET;
        }
    } else {
        for (size_t i = 0; i < liveCluster.size(); ++i) {
            gRrShadow.cluster[i].connected = liveCluster[i].connected;
        }
    }

    auto now = std::chrono::steady_clock::now();

    for (auto it = gRrShadow.activeRuns.begin(); it != gRrShadow.activeRuns.end();) {
        if (now >= it->endTime) {
            WorkerNode& node = gRrShadow.cluster[it->nodeIdx];
            node.freeCpu += it->reqCpu;
            node.freeRamMb += it->reqRamMb;
            for (auto tIt = node.activeTasks.begin(); tIt != node.activeTasks.end(); ++tIt) {
                if (tIt->wlId == it->wlId) {
                    node.activeTasks.erase(tIt);
                    break;
                }
            }
            syncWorkerHeadAliasesLocked(node);
            node.completedCount++;
            gRrShadow.completedCount++;
            it = gRrShadow.activeRuns.erase(it);
        } else {
            ++it;
        }
    }

    while (!gRrShadow.pending.empty()) {
        Workload wl = gRrShadow.pending.front();
        if (exceedsTotalClusterCapacityLocked(wl, gRrShadow.cluster)) {
            gRrShadow.pending.pop_front();
            gRrShadow.rejectedCount++;
            continue;
        }

        bool placed = false;
        size_t nCount = gRrShadow.cluster.size();
        for (size_t offset = 0; offset < nCount; ++offset) {
            size_t candIdx = (gRrShadow.cursor + offset) % nCount;
            WorkerNode& cand = gRrShadow.cluster[candIdx];
            if (cand.connected &&
                cand.freeCpu >= wl.reqCpu && cand.freeRamMb >= wl.reqRamMb) {
                cand.freeCpu -= wl.reqCpu;
                cand.freeRamMb -= wl.reqRamMb;
                cand.activeTasks.push_back(ActiveTask{wl.id, 0, wl.reqCpu, wl.reqRamMb});
                syncWorkerHeadAliasesLocked(cand);
                gRrShadow.placementHistory.push_back({wl.id, cand.id});
                recordIpcHopLocked(wl, candIdx, gRrShadow.cluster, gRrShadow.placementHistory,
                                   gRrShadow.rrDepCount, gRrShadow.rrHopSum);

                int dur = std::max(1, wl.durationSec);
                gRrShadow.activeRuns.push_back(ShadowActiveRun{
                    candIdx, wl.id, wl.reqCpu, wl.reqRamMb,
                    now + std::chrono::seconds(dur)
                });
                gRrShadow.cursor = (candIdx + 1) % nCount;
                gRrShadow.pending.pop_front();
                placed = true;
                break;
            }
        }

        if (!placed) {
            break;
        }
    }
}

void enqueueWorkloadLocked(ClusterSharedState& shared, const Workload& wl) {
    shared.pq->push(wl);
    gRrShadow.pending.push_back(wl);
    stepRoundRobinShadowLocked(*shared.cluster);
    WakeAllConditionVariable(&gWorkCv);
}

json buildClusterStateJsonLocked(const HostTelemetry& liveHost, const ClusterSharedState& shared) {
    const auto& cluster = *shared.cluster;
    const auto& pq = *shared.pq;

    stepRoundRobinShadowLocked(cluster);

    const Workload* bfdHead = pq.empty() ? nullptr : &pq.top();
    const Workload* rrHead = gRrShadow.pending.empty() ? nullptr : &gRrShadow.pending.front();
    ClusterMetricsSummary bfdMetrics = computeClusterMetricsLocked(cluster, bfdHead);
    ClusterMetricsSummary rrMetrics = computeClusterMetricsLocked(gRrShadow.cluster, rrHead);

    bool anyActivity = (bfdMetrics.usedCpu > 0 || rrMetrics.usedCpu > 0 ||
                        !pq.empty() || !gRrShadow.pending.empty());
    if (anyActivity) {
        gRrShadow.metricSamples++;
        gRrShadow.sumBfdFrag += bfdMetrics.fragmentationIndex;
        gRrShadow.sumRrFrag += rrMetrics.fragmentationIndex;
        if (bfdMetrics.fragmentationIndex > gRrShadow.peakBfdFrag) {
            gRrShadow.peakBfdFrag = bfdMetrics.fragmentationIndex;
        }
        if (rrMetrics.fragmentationIndex > gRrShadow.peakRrFrag) {
            gRrShadow.peakRrFrag = rrMetrics.fragmentationIndex;
        }
        if (bfdMetrics.strandedRamMb > gRrShadow.peakBfdStrandedRamMb) {
            gRrShadow.peakBfdStrandedRamMb = bfdMetrics.strandedRamMb;
        }
        if (rrMetrics.strandedRamMb > gRrShadow.peakRrStrandedRamMb) {
            gRrShadow.peakRrStrandedRamMb = rrMetrics.strandedRamMb;
        }
    }

    unsigned long totalCompleted = 0;
    unsigned long totalRejected = 0;
    double sumRttMs = 0.0;

    json nodesJson = json::array();
    for (const auto& n : cluster) {
        int nUsedCpu = n.totalCpu - n.freeCpu;
        int nUsedRam = n.totalRamMb - n.freeRamMb;
        double avgRtt = (n.completedCount > 0) ? (n.cumulativeRttMs / static_cast<double>(n.completedCount)) : 0.0;

        totalCompleted += n.completedCount;
        totalRejected += n.rejectedCount;
        sumRttMs += n.cumulativeRttMs;

        json activeTasksJson = json::array();
        for (const auto& t : n.activeTasks) {
            activeTasksJson.push_back({
                {"wlId", t.wlId},
                {"pid", static_cast<unsigned long long>(t.pid)},
                {"reqCpu", t.reqCpu},
                {"reqRamMb", t.reqRamMb}
            });
        }

        nodesJson.push_back({
            {"id", n.id},
            {"port", n.port},
            {"totalCpu", n.totalCpu},
            {"freeCpu", n.freeCpu},
            {"usedCpu", nUsedCpu},
            {"totalRamMb", n.totalRamMb},
            {"freeRamMb", n.freeRamMb},
            {"usedRamMb", nUsedRam},
            {"activeWlId", n.activeWlId},
            {"activeChildPid", static_cast<unsigned long long>(n.activeChildPid)},
            {"activeTasks", activeTasksJson},
            {"completedCount", n.completedCount},
            {"rejectedCount", n.rejectedCount},
            {"avgRttMs", avgRtt},
            {"connected", n.connected}
        });
    }

    double avgClusterRttMs = (totalCompleted > 0)
        ? (sumRttMs / static_cast<double>(totalCompleted))
        : 0.0;

    double avgBfdFrag = (gRrShadow.metricSamples > 0)
        ? (gRrShadow.sumBfdFrag / static_cast<double>(gRrShadow.metricSamples))
        : bfdMetrics.fragmentationIndex;
    double avgRrFrag = (gRrShadow.metricSamples > 0)
        ? (gRrShadow.sumRrFrag / static_cast<double>(gRrShadow.metricSamples))
        : rrMetrics.fragmentationIndex;
    double bfdAvgHops = (gRrShadow.bfdDepCount > 0)
        ? (static_cast<double>(gRrShadow.bfdHopSum) / static_cast<double>(gRrShadow.bfdDepCount))
        : 0.0;
    double rrAvgHops = (gRrShadow.rrDepCount > 0)
        ? (static_cast<double>(gRrShadow.rrHopSum) / static_cast<double>(gRrShadow.rrDepCount))
        : 0.0;

    double fragReductionPct = (avgRrFrag > 1e-6)
        ? (100.0 * (avgRrFrag - avgBfdFrag) / avgRrFrag)
        : 0.0;
    double strandedRamReductionPct = (gRrShadow.peakRrStrandedRamMb > 0)
        ? (100.0 * static_cast<double>(gRrShadow.peakRrStrandedRamMb - gRrShadow.peakBfdStrandedRamMb) /
           static_cast<double>(gRrShadow.peakRrStrandedRamMb))
        : 0.0;

    return {
        {"host", {
            {"logicalCpus", static_cast<unsigned long long>(liveHost.logicalCpus)},
            {"cpuBusyPct", liveHost.cpuBusyPct},
            {"totalPhysMb", liveHost.totalPhysMb},
            {"availPhysMb", liveHost.availPhysMb},
            {"memLoadPct", static_cast<unsigned long long>(liveHost.memLoadPct)}
        }},
        {"nodes", nodesJson},
        {"queueDepth", pq.size()},
        {"totalCpu", bfdMetrics.totalCpu},
        {"freeCpu", bfdMetrics.freeCpu},
        {"usedCpu", bfdMetrics.usedCpu},
        {"totalRamMb", bfdMetrics.totalRamMb},
        {"freeRamMb", bfdMetrics.freeRamMb},
        {"usedRamMb", bfdMetrics.usedRamMb},
        {"strandedCpu", bfdMetrics.strandedCpu},
        {"strandedRamMb", bfdMetrics.strandedRamMb},
        {"fragmentationIndex", bfdMetrics.fragmentationIndex},
        {"totalCompleted", totalCompleted},
        {"totalRejected", totalRejected},
        {"avgClusterRttMs", avgClusterRttMs},
        {"dbReady", gDbReady},
        {"comparison", {
            {"samples", static_cast<unsigned long long>(gRrShadow.metricSamples)},
            {"bfd", {
                {"liveFrag", bfdMetrics.fragmentationIndex},
                {"avgFrag", avgBfdFrag},
                {"peakFrag", gRrShadow.peakBfdFrag},
                {"strandedCpu", bfdMetrics.strandedCpu},
                {"strandedRamMb", bfdMetrics.strandedRamMb},
                {"peakStrandedRamMb", gRrShadow.peakBfdStrandedRamMb},
                {"avgIpcHops", bfdAvgHops},
                {"queueDepth", pq.size()},
                {"completedCount", totalCompleted}
            }},
            {"roundRobin", {
                {"liveFrag", rrMetrics.fragmentationIndex},
                {"avgFrag", avgRrFrag},
                {"peakFrag", gRrShadow.peakRrFrag},
                {"strandedCpu", rrMetrics.strandedCpu},
                {"strandedRamMb", rrMetrics.strandedRamMb},
                {"peakStrandedRamMb", gRrShadow.peakRrStrandedRamMb},
                {"avgIpcHops", rrAvgHops},
                {"queueDepth", gRrShadow.pending.size()},
                {"completedCount", gRrShadow.completedCount},
                {"rejectedCount", gRrShadow.rejectedCount}
            }},
            {"fragReductionPct", fragReductionPct},
            {"strandedRamReductionPct", strandedRamReductionPct}
        }}
    };
}

bool queryMySqlLogsLocked(json& outArray) {
    if (!gDbReady || !gMySqlConn || !fn_mysql_query ||
        !fn_mysql_store_result || !fn_mysql_fetch_row || !fn_mysql_free_result) {
        return false;
    }

    const char* primarySql =
        "SELECT log_id, workload_id, dep_workload_id, node_id, req_cpu, req_ram, "
        "rtt_ms, stage, status, worker_reply, created_at "
        "FROM allocation_logs ORDER BY log_id DESC LIMIT 40";

    const char* legacySql =
        "SELECT id AS log_id, workload_id, dep_workload_id, node_id, req_cpu, req_ram, "
        "rtt_ms, stage, status, worker_reply, created_at "
        "FROM allocation_logs ORDER BY id DESC LIMIT 40";

    if (fn_mysql_query(gMySqlConn, primarySql) != 0) {
        if (fn_mysql_query(gMySqlConn, legacySql) != 0) {
            return false;
        }
    }

    MYSQL_RES* res = fn_mysql_store_result(gMySqlConn);
    if (!res) return false;

    outArray = json::array();
    MYSQL_ROW row = nullptr;
    while ((row = fn_mysql_fetch_row(res)) != nullptr) {
        auto safeStr = [&](int idx) -> std::string {
            return row[idx] ? std::string(row[idx]) : std::string("");
        };
        auto safeLL = [&](int idx) -> long long {
            return row[idx] ? std::strtoll(row[idx], nullptr, 10) : 0LL;
        };
        auto safeInt = [&](int idx) -> int {
            return row[idx] ? std::atoi(row[idx]) : 0;
        };
        auto safeDouble = [&](int idx) -> double {
            return row[idx] ? std::strtod(row[idx], nullptr) : 0.0;
        };

        outArray.push_back({
            {"log_id", safeLL(0)},
            {"workload_id", safeInt(1)},
            {"dep_workload_id", safeInt(2)},
            {"node_id", safeInt(3)},
            {"req_cpu", safeInt(4)},
            {"req_ram", safeInt(5)},
            {"rtt_ms", safeDouble(6)},
            {"stage", safeStr(7)},
            {"status", safeStr(8)},
            {"worker_reply", safeStr(9)},
            {"created_at", safeStr(10)}
        });
    }

    fn_mysql_free_result(res);
    return true;
}

json buildRingBufferLogsLocked() {
    json arr = json::array();
    size_t count = 0;
    for (auto it = gLogRingBuffer.rbegin(); it != gLogRingBuffer.rend() && count < 40; ++it, ++count) {
        arr.push_back({
            {"log_id", it->logId},
            {"workload_id", it->workloadId},
            {"dep_workload_id", it->depWorkloadId},
            {"node_id", it->nodeId},
            {"req_cpu", it->reqCpu},
            {"req_ram", it->reqRamMb},
            {"rtt_ms", it->rttMs},
            {"stage", it->stage},
            {"status", it->status},
            {"worker_reply", it->workerReply},
            {"created_at", it->createdAt}
        });
    }
    return arr;
}

void reapFinishedTaskThreadsLocked() {
    for (auto it = gTaskThreads.begin(); it != gTaskThreads.end();) {
        if (WaitForSingleObject(*it, 0) == WAIT_OBJECT_0) {
            CloseHandle(*it);
            it = gTaskThreads.erase(it);
        } else {
            ++it;
        }
    }
}

DWORD WINAPI taskExecutionThreadProc(LPVOID param) {
    TaskExecArg* rawArg = static_cast<TaskExecArg*>(param);
    TaskExecArg arg = *rawArg;
    delete rawArg;

    auto& cluster = *arg.state->cluster;
    size_t idx = arg.workerIndex;
    const Workload& wl = arg.wl;

    SOCKET sock = INVALID_SOCKET;
    bool connectedOk = tryConnectLoopback(arg.workerPort, sock);
    bool sentOk = false;
    std::string reply;

    auto tStart = std::chrono::steady_clock::now();
    if (connectedOk) {
        std::string payload = "SUBMIT|WL=" + std::to_string(wl.id) +
                              "|CPU=" + std::to_string(wl.reqCpu) +
                              "|RAM=" + std::to_string(wl.reqRamMb) +
                              "|DUR=" + std::to_string(wl.durationSec) +
                              "|NOTIFY_START=1\n";

        sentOk = sendAll(sock, payload);
        if (sentOk) {
            while (true) {
                std::string line = recvLine(sock);
                if (line.empty()) {
                    reply.clear();
                    break;
                }
                if (line.rfind("STARTED|", 0) == 0) {
                    DWORD livePid = parsePidFromReply(line);
                    if (livePid > 0) {
                        LockGuardCS lock(&gStateCs);
                        WorkerNode& node = cluster[idx];
                        for (auto& t : node.activeTasks) {
                            if (t.wlId == wl.id) {
                                t.pid = livePid;
                                break;
                            }
                        }
                        syncWorkerHeadAliasesLocked(node);
                    }
                    continue;
                }
                reply = line;
                break;
            }
        }
        closesocket(sock);
    }
    auto tEnd = std::chrono::steady_clock::now();
    double rttMs = std::chrono::duration<double, std::milli>(tEnd - tStart).count();

    {
        LockGuardCS lock(&gStateCs);
        WorkerNode& node = cluster[idx];
        node.freeCpu += wl.reqCpu;
        node.freeRamMb += wl.reqRamMb;
        for (auto it = node.activeTasks.begin(); it != node.activeTasks.end(); ++it) {
            if (it->wlId == wl.id) {
                node.activeTasks.erase(it);
                break;
            }
        }
        syncWorkerHeadAliasesLocked(node);

        if (!connectedOk || !sentOk || reply.empty() || reply.rfind("OK|", 0) != 0) {
            if (!connectedOk || !sentOk || reply.empty()) {
                if (node.persistentSock != INVALID_SOCKET) {
                    closesocket(node.persistentSock);
                    node.persistentSock = INVALID_SOCKET;
                }
                node.connected = false;
            }
            logAllocationTxLocked(wl.id, wl.ipcDependencyId, arg.workerId,
                                  wl.reqCpu, wl.reqRamMb, rttMs,
                                  "COMPLETED", "ERR",
                                  !connectedOk ? "Worker connection failed"
                                               : (reply.empty() ? "Socket/Worker error" : reply));
            std::cerr << "\n[CN ERROR] Worker " << arg.workerId << " dropped WL " << wl.id
                      << ". Capacity released.\n> ";
            std::cerr.flush();
            WakeAllConditionVariable(&gWorkCv);
            return 0;
        }

        node.completedCount++;
        node.cumulativeRttMs += rttMs;

        logAllocationTxLocked(wl.id, wl.ipcDependencyId, arg.workerId,
                              wl.reqCpu, wl.reqRamMb, rttMs,
                              "COMPLETED", "OK", reply);

        std::cout << "\n[DONE] WL " << wl.id << " -> Worker " << arg.workerId
                  << " (:" << arg.workerPort << ") | RTT=" << std::fixed
                  << std::setprecision(2) << rttMs << " ms | " << reply << "\n> ";
        std::cout.flush();
        WakeAllConditionVariable(&gWorkCv);
    }

    return 0;
}

DWORD WINAPI schedulerThreadProc(LPVOID param) {
    ClusterSharedState* shared = static_cast<ClusterSharedState*>(param);
    auto& pq = *shared->pq;
    auto& cluster = *shared->cluster;
    auto& placementHistory = *shared->placementHistory;

    while (gRunning.load()) {
        std::vector<std::pair<size_t, int>> toReconnect;
        {
            LockGuardCS lock(&gStateCs);
            for (size_t i = 0; i < cluster.size(); ++i) {
                if (!cluster[i].connected || cluster[i].persistentSock == INVALID_SOCKET) {
                    toReconnect.push_back({i, cluster[i].port});
                }
            }
        }

        for (const auto& item : toReconnect) {
            if (!gRunning.load()) break;
            SOCKET probeSock = INVALID_SOCKET;
            if (tryConnectLoopback(item.second, probeSock)) {
                LockGuardCS lock(&gStateCs);
                WorkerNode& node = cluster[item.first];
                if (gRunning.load() && (!node.connected || node.persistentSock == INVALID_SOCKET)) {
                    node.persistentSock = probeSock;
                    node.connected = true;
                } else {
                    closesocket(probeSock);
                }
            }
        }

        {
            LockGuardCS lock(&gStateCs);
            reapFinishedTaskThreadsLocked();

            while (gRunning.load() && !pq.empty()) {
                Workload topWl = pq.top();
                if (exceedsTotalClusterCapacityLocked(topWl, cluster)) {
                    pq.pop();
                    if (!cluster.empty()) cluster[0].rejectedCount++;
                    logAllocationTxLocked(topWl.id, topWl.ipcDependencyId, 0,
                                          topWl.reqCpu, topWl.reqRamMb, 0.0,
                                          "DISPATCHED", "REJECTED", "Exceeds total worker capacity");
                    std::cout << "\n[REJECTED] WL " << topWl.id << " (CPU=" << topWl.reqCpu
                              << ", RAM=" << topWl.reqRamMb << " MB) exceeds worker pool limits.\n> ";
                    std::cout.flush();
                    continue;
                }

                std::vector<Workload> skipped;
                Workload chosen{};
                bool foundRunnable = false;

                while (!pq.empty()) {
                    Workload cand = pq.top();
                    pq.pop();
                    if (anyNodeCanFitLocked(cand, cluster)) {
                        chosen = cand;
                        foundRunnable = true;
                        break;
                    }
                    skipped.push_back(cand);
                }

                for (const auto& item : skipped) {
                    pq.push(item);
                }

                if (!foundRunnable) {
                    break;
                }

                int bestIdx = selectBestNodeIndexLocked(chosen, cluster, placementHistory, true);
                if (bestIdx < 0 || static_cast<size_t>(bestIdx) >= cluster.size()) {
                    pq.push(chosen);
                    break;
                }

                size_t idx = static_cast<size_t>(bestIdx);
                WorkerNode& node = cluster[idx];
                node.freeCpu -= chosen.reqCpu;
                node.freeRamMb -= chosen.reqRamMb;
                node.activeTasks.push_back(ActiveTask{chosen.id, 0, chosen.reqCpu, chosen.reqRamMb});
                syncWorkerHeadAliasesLocked(node);

                placementHistory.push_back({chosen.id, node.id});
                recordIpcHopLocked(chosen, idx, cluster, placementHistory,
                                   gRrShadow.bfdDepCount, gRrShadow.bfdHopSum);

                logAllocationTxLocked(chosen.id, chosen.ipcDependencyId, node.id,
                                      chosen.reqCpu, chosen.reqRamMb, 0.0,
                                      "DISPATCHED", "OK", "Sent to worker");

                auto* taskArg = new TaskExecArg{shared, idx, chosen, node.id, node.port};
                HANDLE hTask = CreateThread(nullptr, 0, taskExecutionThreadProc, taskArg, 0, nullptr);
                if (hTask) {
                    gTaskThreads.push_back(hTask);
                } else {
                    delete taskArg;
                    node.freeCpu += chosen.reqCpu;
                    node.freeRamMb += chosen.reqRamMb;
                    for (auto it = node.activeTasks.begin(); it != node.activeTasks.end(); ++it) {
                        if (it->wlId == chosen.id) {
                            node.activeTasks.erase(it);
                            break;
                        }
                    }
                    syncWorkerHeadAliasesLocked(node);
                    pq.push(chosen);
                    break;
                }
            }

            if (!gRunning.load()) break;
            SleepConditionVariableCS(&gWorkCv, &gStateCs, 100);
        }
    }

    return 0;
}

std::string resolveWebDir() {
    DWORD attrs = GetFileAttributesA("./web");
    if (attrs != INVALID_FILE_ATTRIBUTES && (attrs & FILE_ATTRIBUTE_DIRECTORY)) {
        return "./web";
    }
    char path[MAX_PATH] = {0};
    DWORD len = GetModuleFileNameA(nullptr, path, MAX_PATH);
    if (len > 0) {
        std::string full(path, len);
        size_t sep = full.find_last_of("\\/");
        if (sep != std::string::npos) {
            std::string candidate = full.substr(0, sep) + "\\web";
            DWORD cAttrs = GetFileAttributesA(candidate.c_str());
            if (cAttrs != INVALID_FILE_ATTRIBUTES && (cAttrs & FILE_ATTRIBUTE_DIRECTORY)) {
                return candidate;
            }
        }
    }
    return "./web";
}

DWORD WINAPI httpServerThreadProc(LPVOID param) {
    HttpThreadArg* arg = static_cast<HttpThreadArg*>(param);
    ClusterSharedState* shared = arg->state;
    httplib::Server* svr = arg->server;

    std::string webDir = resolveWebDir();
    svr->set_mount_point("/", webDir.c_str());

    svr->Get("/api/cluster/state", [shared](const httplib::Request&, httplib::Response& res) {
        HostTelemetry liveHost = queryLiveHostTelemetry();
        json payload;
        {
            LockGuardCS lock(&gStateCs);
            payload = buildClusterStateJsonLocked(liveHost, *shared);
        }
        res.set_content(payload.dump(), "application/json");
    });

    svr->Get("/api/logs", [](const httplib::Request&, httplib::Response& res) {
        json logs = json::array();
        bool fromDb = false;
        {
            LockGuardCS lock(&gStateCs);
            fromDb = queryMySqlLogsLocked(logs);
            if (!fromDb) {
                logs = buildRingBufferLogsLocked();
            }
        }
        res.set_header("X-Log-Source", fromDb ? "mysql" : "memory");
        res.set_content(logs.dump(), "application/json");
    });

    svr->Post("/api/workloads", [shared](const httplib::Request& req, httplib::Response& res) {
        try {
            json body = json::parse(req.body);
            json items = json::array();
            if (body.contains("workloads") && body["workloads"].is_array()) {
                items = body["workloads"];
            } else if (body.is_object()) {
                items.push_back(body);
            } else {
                res.status = 400;
                res.set_content(json({{"error", "Expected JSON object with 'workloads' array"}}).dump(),
                                "application/json");
                return;
            }

            if (items.empty()) {
                res.status = 400;
                res.set_content(json({{"error", "Workloads array cannot be empty"}}).dump(),
                                "application/json");
                return;
            }

            std::vector<Workload> parsed;
            std::vector<int> depIndices;
            parsed.reserve(items.size());
            depIndices.reserve(items.size());

            for (const auto& item : items) {
                int cpu = item.value("cpu", 0);
                int ramMb = item.value("ram_mb", 0);
                int durSec = item.value("duration_sec", 5);
                int depId = item.value("dep_id", 0);
                int depIdx = item.value("dep_index", -1);

                if (cpu <= 0 || ramMb <= 0) {
                    res.status = 400;
                    res.set_content(json({{"error", "Each workload requires cpu > 0 and ram_mb > 0"}}).dump(),
                                    "application/json");
                    return;
                }
                if (durSec <= 0) durSec = 5;
                if (depId < 0) depId = 0;

                int wlId = gNextWorkloadId.fetch_add(1);
                parsed.push_back(Workload{wlId, cpu, ramMb, depId, durSec});
                depIndices.push_back(depIdx);
            }

            for (size_t i = 0; i < parsed.size(); ++i) {
                if (parsed[i].ipcDependencyId == 0 && depIndices[i] >= 0 &&
                    static_cast<size_t>(depIndices[i]) < parsed.size() &&
                    static_cast<size_t>(depIndices[i]) != i) {
                    parsed[i].ipcDependencyId = parsed[static_cast<size_t>(depIndices[i])].id;
                }
            }

            json idsJson = json::array();
            json queuedJson = json::array();
            {
                LockGuardCS lock(&gStateCs);
                for (const auto& w : parsed) {
                    enqueueWorkloadLocked(*shared, w);
                    idsJson.push_back(w.id);
                    queuedJson.push_back({
                        {"workload_id", w.id},
                        {"cpu", w.reqCpu},
                        {"ram_mb", w.reqRamMb},
                        {"duration_sec", w.durationSec},
                        {"dep_id", w.ipcDependencyId}
                    });
                }
            }

            res.status = 202;
            res.set_content(json({
                {"status", "accepted"},
                {"workload_ids", idsJson},
                {"queued", queuedJson}
            }).dump(), "application/json");
        } catch (const std::exception& ex) {
            res.status = 400;
            res.set_content(json({{"error", std::string("Invalid JSON: ") + ex.what()}}).dump(),
                            "application/json");
        }
    });

    svr->Post("/api/sample", [shared](const httplib::Request&, httplib::Response& res) {
        HostTelemetry snap = queryLiveHostTelemetry();
        int sampledCpu = std::max(1, static_cast<int>((snap.cpuBusyPct / 100.0) * snap.logicalCpus / 2.0));
        if (sampledCpu > static_cast<int>(snap.logicalCpus / 2)) {
            sampledCpu = std::max(1, static_cast<int>(snap.logicalCpus / 2));
        }
        int sampledRamMb = std::max(32, static_cast<int>(std::min<unsigned long long>(256ULL, snap.availPhysMb / 16ULL)));

        int newId = gNextWorkloadId.fetch_add(1);
        {
            LockGuardCS lock(&gStateCs);
            enqueueWorkloadLocked(*shared, Workload{newId, sampledCpu, sampledRamMb, 0, 5});
        }

        res.status = 202;
        res.set_content(json({
            {"status", "accepted"},
            {"workload_id", newId},
            {"cpu", sampledCpu},
            {"ram_mb", sampledRamMb},
            {"duration_sec", 5}
        }).dump(), "application/json");
    });

    std::cout << "[HTTP] Web telemetry server listening on http://0.0.0.0:8080 (serving ./web)\n";
    if (!svr->listen("0.0.0.0", 8080)) {
        if (gRunning.load()) {
            std::cerr << "[HTTP] Failed to bind HTTP server on port 8080.\n";
        }
    }
    return 0;
}

} // namespace

int main() {
    InitializeCriticalSection(&gStateCs);
    InitializeConditionVariable(&gWorkCv);
    loadMySqlRuntime();

    WSADATA wsaData;
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        std::cerr << "[MASTER] WSAStartup failed.\n";
        closeMySqlRuntime();
        DeleteCriticalSection(&gStateCs);
        return 1;
    }

    HostTelemetry initialHost = queryLiveHostTelemetry();
    std::cout << "[OS TELEMETRY] Logical CPUs: " << initialHost.logicalCpus
              << " | Live CPU Busy: " << std::fixed << std::setprecision(1) << initialHost.cpuBusyPct << "%"
              << " | Physical RAM: " << initialHost.availPhysMb << " MB free / "
              << initialHost.totalPhysMb << " MB total\n";

    std::vector<WorkerNode> cluster = buildClusterFromRealLaptop(initialHost);

    for (auto& node : cluster) {
        connectWorker(node);
        std::cout << "[CN] Worker " << node.id << " (127.0.0.1:" << node.port << ") ["
                  << (node.connected ? "ONLINE" : "OFFLINE") << "] -> "
                  << node.totalCpu << " CPU, " << node.totalRamMb << " MB RAM\n";
    }

    std::vector<std::pair<int, int>> placementHistory;
    std::priority_queue<Workload> pq;

    ClusterSharedState sharedState{&pq, &cluster, &placementHistory};
    HANDLE schedulerThread = CreateThread(nullptr, 0, schedulerThreadProc, &sharedState, 0, nullptr);

    httplib::Server httpServer;
    HttpThreadArg httpArg{&sharedState, &httpServer};
    HANDLE httpThread = CreateThread(nullptr, 0, httpServerThreadProc, &httpArg, 0, nullptr);

    std::cout << "\nLive Commands (CLI + Web Dashboard at http://localhost:8080):\n"
              << "  submit <cpu> <ram_mb> [dep_wl_id] [dur_sec]  -> Queue a live OS workload\n"
              << "  sample                                       -> Create workload from live laptop CPU/RAM load\n"
              << "  status                                       -> Show real host + worker pool status\n"
              << "  quit                                         -> Shutdown cleanly\n\n";

    std::string line;
    while (gRunning.load()) {
        std::cout << "> ";
        if (!std::getline(std::cin, line)) break;

        std::istringstream iss(line);
        std::string cmd;
        iss >> cmd;
        if (cmd.empty()) continue;

        if (cmd == "quit" || cmd == "exit") {
            gRunning.store(false);
            break;
        } else if (cmd == "status") {
            HostTelemetry snap = queryLiveHostTelemetry();
            LockGuardCS lock(&gStateCs);
            printClusterStatusLocked(snap, cluster, pq.size());
        } else if (cmd == "sample") {
            HostTelemetry snap = queryLiveHostTelemetry();
            int sampledCpu = std::max(1, static_cast<int>((snap.cpuBusyPct / 100.0) * snap.logicalCpus / 2.0));
            if (sampledCpu > static_cast<int>(snap.logicalCpus / 2)) {
                sampledCpu = std::max(1, static_cast<int>(snap.logicalCpus / 2));
            }
            int sampledRamMb = std::max(32, static_cast<int>(std::min<unsigned long long>(256ULL, snap.availPhysMb / 16ULL)));

            int newId = gNextWorkloadId.fetch_add(1);
            {
                LockGuardCS lock(&gStateCs);
                enqueueWorkloadLocked(sharedState, Workload{newId, sampledCpu, sampledRamMb, 0, 5});
            }
            std::cout << "[SAMPLED HOST] Queued WL " << newId << " (CPU=" << sampledCpu
                      << ", RAM=" << sampledRamMb << " MB, DUR=5s) from live "
                      << std::fixed << std::setprecision(1) << snap.cpuBusyPct
                      << "% CPU / " << snap.availPhysMb << " MB free RAM.\n";
        } else if (cmd == "submit") {
            int cpu = 0, ramMb = 0, dep = 0, durSec = 5;
            if (!(iss >> cpu >> ramMb) || cpu <= 0 || ramMb <= 0) {
                std::cout << "Usage: submit <cpu> <ram_mb> [dep_wl_id] [dur_sec]\n";
                continue;
            }
            if (iss >> dep) {
                if (!(iss >> durSec) || durSec <= 0) durSec = 5;
            }

            int newId = gNextWorkloadId.fetch_add(1);
            {
                LockGuardCS lock(&gStateCs);
                enqueueWorkloadLocked(sharedState, Workload{newId, cpu, ramMb, dep, durSec});
            }
            std::cout << "[QUEUED] WL " << newId << " (CPU=" << cpu << ", RAM=" << ramMb
                      << " MB, DEP=" << dep << ", DUR=" << durSec << "s)\n";
        } else {
            std::cout << "Unknown command. Use: submit <cpu> <ram_mb> [dep_wl_id] [dur_sec], sample, status, quit\n";
        }
    }

    gRunning.store(false);
    WakeAllConditionVariable(&gWorkCv);
    httpServer.stop();

    if (httpThread) {
        WaitForSingleObject(httpThread, INFINITE);
        CloseHandle(httpThread);
    }

    if (schedulerThread) {
        WaitForSingleObject(schedulerThread, INFINITE);
        CloseHandle(schedulerThread);
    }

    std::vector<HANDLE> remainingTasks;
    {
        LockGuardCS lock(&gStateCs);
        remainingTasks.swap(gTaskThreads);
    }
    for (HANDLE h : remainingTasks) {
        WaitForSingleObject(h, INFINITE);
        CloseHandle(h);
    }

    for (auto& node : cluster) {
        if (node.persistentSock != INVALID_SOCKET) {
            if (node.connected) {
                sendAll(node.persistentSock, "QUIT\n");
                recvLine(node.persistentSock);
            }
            closesocket(node.persistentSock);
            node.persistentSock = INVALID_SOCKET;
            node.connected = false;
        }
    }

    WSACleanup();
    closeMySqlRuntime();
    DeleteCriticalSection(&gStateCs);
    return 0;
}
