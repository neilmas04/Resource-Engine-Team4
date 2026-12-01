CXX ?= g++
CXXFLAGS := -std=c++17 -O2 -Iinclude
LDFLAGS := -lws2_32

TARGETS := workload_runner.exe worker.exe master.exe

.PHONY: all clean

all: $(TARGETS)

workload_runner.exe: src/workload_runner.cpp
	$(CXX) $(CXXFLAGS) $< -o $@

worker.exe: src/worker.cpp
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDFLAGS)

master.exe: src/master.cpp include/httplib.h include/nlohmann/json.hpp
	$(CXX) $(CXXFLAGS) $< -o $@ $(LDFLAGS)

clean:
	rm -f $(TARGETS)
