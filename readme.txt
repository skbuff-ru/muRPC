enable server logs:
	cmake -DMURPC_ENABLE_LOGGING=ON ..
enable development logs:
	cmake -DMURPC_ENABLE_DEVEL_LOGGING=ON ..
use rapidjson:
	cmake -DMURPC_JSON_BACKEND=rapidjson ../
enable debug:
	cmake -DCMAKE_BUILD_TYPE=Debug ../
enable cepoll debug:
	cmake -DCEPOLL_DEBUG=ON ../
clang test:
	cmake -DCMAKE_BUILD_TYPE=Debug       -DCMAKE_C_COMPILER=clang       -DCMAKE_CXX_COMPILER=clang++       -DCMAKE_CXX_FLAGS_DEBUG="-O1 -g -Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion -Wfloat-equal -Wundef -Wshadow -Wcast-align -Wmissing-declarations -Wredundant-decls -Wnon-virtual-dtor -Woverloaded-virtual -Wctor-dtor-privacy -Wdisabled-optimization -fsanitize=address,undefined -fno-omit-frame-pointer"  ..

Logging Options:
- MURPC_ENABLE_LOGGING: Enables general logging including connection status (LOG_X macros)
- MURPC_ENABLE_DEVEL_LOGGING: Enables development-specific logging (LOG_DEVEL macro)

reqs:
	sudo apt install clang-format
