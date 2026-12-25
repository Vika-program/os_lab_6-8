all: manager worker

manager: manager.cpp
	g++ -o manager manager.cpp -std=c++17 -lzmq

worker: worker.cpp
	g++ -o worker worker.cpp -std=c++17 -lzmq

run: all
	./manager

trace: all
	strace -f -o strace.txt ./manager

clean:
	rm -f manager worker strace.txt