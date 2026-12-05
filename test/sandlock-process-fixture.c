#define _GNU_SOURCE
#include <assert.h>
#include <fcntl.h>
#include <linux/openat2.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <unistd.h>

static char first_byte(int fd) {
	char value;
	assert(fd >= 0 && read(fd, &value, 1) == 1);
	assert(close(fd) == 0);
	return value;
}

static void fork_directory(void) {
	_Atomic int *moved = mmap(NULL, sizeof(*moved), PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
	assert(moved != MAP_FAILED && !chdir("forked"));
	atomic_init(moved, 0);
	pid_t child = fork();
	assert(child >= 0);
	if (!child) {
		// The child's first filesystem notification occurs after its parent changes cwd.
		while (!atomic_load(moved)) {}
		_exit(first_byte(open("identity", O_RDONLY)) != 'F');
	}
	assert(!chdir("../moved"));
	atomic_store(moved, 1);
	int status;
	assert(waitpid(child, &status, 0) == child && status == 0);
	assert(first_byte(open("identity", O_RDONLY)) == 'M');
}

// Call the named ABI directly: glibc implements several legacy names using their *at equivalents.
static long filesystem_call(const char *op, int from, int to) {
	const char *entry = "../data/entry", *result = "../data/result", *link_text = "link-payload/target";
	char *const argv[] = {"true", NULL};
	struct open_how how = {.flags = O_RDONLY};
	struct stat st;
	char data[64] = {0};

#define CALL(name, ...) if (!strcmp(op, #name)) return syscall(SYS_##name, __VA_ARGS__)
	CALL(openat, from, entry, O_RDONLY);
	CALL(openat2, from, entry, &how, sizeof(how));
	CALL(execve, entry, argv, environ);
	CALL(execveat, from, entry, argv, environ, 0);
	CALL(mkdirat, from, entry, 0700);
	CALL(mknodat, from, entry, S_IFIFO | 0600, 0);
	CALL(unlinkat, from, entry, 0);
	CALL(truncate, entry, 1);
	CALL(symlinkat, link_text, to, result);
	CALL(linkat, from, entry, to, result, 0);
	CALL(renameat2, from, entry, to, result, 0);
	CALL(fchmodat, from, entry, 0600);
#ifdef SYS_renameat
	CALL(renameat, from, entry, to, result);
#endif
#ifdef SYS_open
	const char *new_name = "../../destination/data/result";
	CALL(open, entry, O_RDONLY);
	CALL(mkdir, entry, 0700);
	CALL(mknod, entry, S_IFIFO | 0600, 0);
	CALL(rmdir, entry);
	CALL(unlink, entry);
	CALL(symlink, link_text, new_name);
	CALL(link, entry, new_name);
	CALL(rename, entry, new_name);
#endif
#undef CALL
	if (!strcmp(op, "newfstatat")) return syscall(SYS_newfstatat, from, entry, &st, 0) == 0 && S_ISREG(st.st_mode) ? 0 : -1;
	if (!strcmp(op, "readlinkat")) return readlinkat(from, entry, data, sizeof(data)-1) > 0 && !strcmp(data, link_text) ? 0 : -1;
	if (!strcmp(op, "read")) {
		int ends[2];
		assert(!pipe(ends) && write(ends[1], "r", 1) == 1);
		return first_byte(ends[0]) == 'r' ? 0 : -1;
	}
	return -1;
}

int main(int argc, char **argv) {
	if (argc == 2 && !strcmp(argv[1], "fork")) {
		fork_directory();
	} else if (argc == 3 && !strcmp(argv[1], "aliases")) {
		for (int i = 0; i < atoi(argv[2]); i++) {
			char name[32];
			snprintf(name, sizeof(name), "%d", i);
			assert(first_byte(open(name, O_RDONLY)) == 'x');
		}
	} else if (argc == 5) {
		int from = open(argv[2], O_RDONLY | O_DIRECTORY), to = open(argv[3], O_RDONLY | O_DIRECTORY);
		int current = open(argv[4], O_RDONLY | O_DIRECTORY);
		assert(from >= 0 && to >= 0 && current >= 0 && !fchdir(current));
		if (filesystem_call(argv[1], from, to) < 0) { perror(argv[1]); return 1; }
	} else {
		for (int i = 1; i < argc; i++) puts(argv[i]);
	}
	return 0;
}
