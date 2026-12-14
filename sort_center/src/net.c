#define _POSIX_C_SOURCE 200809L
#include "net.h"
#include <arpa/inet.h>
#include <errno.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

uint64_t time_ms(void) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return (uint64_t)now.tv_sec * 1000 + (uint64_t)now.tv_nsec / 1000000;
}

int net_address(const char *ip, const char *port, struct sockaddr_in *address) {
    char *end;
    *address = (struct sockaddr_in){.sin_family = AF_INET};
    unsigned long number = strtoul(port, &end, 10);
    if (*port < '0' || *port > '9' || *end || number == 0 || number > 65535 ||
        inet_pton(AF_INET, ip, &address->sin_addr) != 1) {
        errno = EINVAL;
        return -1;
    }
    address->sin_port = htons((unsigned short)number);
    return 0;
}

int net_connect(const char *ip, const char *port, int type) {
    struct sockaddr_in address;
    if (net_address(ip, port, &address) != 0) return -1;
    int fd = socket(AF_INET, type, 0);
    if (fd < 0) return -1;
    if (connect(fd, (struct sockaddr *)&address, sizeof(address)) == 0) return fd;
    int saved_errno = errno;
    close(fd);
    errno = saved_errno;
    return -1;
}

int tcp_write(int fd, const char *data, size_t size) {
    while (size) {
        ssize_t sent = send(fd, data, size, MSG_NOSIGNAL);
        if (sent < 0 && errno == EINTR) continue;
        if (sent <= 0) return -1;
        data += sent;
        size -= (size_t)sent;
    }
    return 0;
}
