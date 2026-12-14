#define _POSIX_C_SOURCE 200809L
#include "udp_client.h"
#include <errno.h>
#include <string.h>
#include <stdio.h>
#include <unistd.h>

static int print_log(const char *data, size_t count) {
    while (count) {
        ssize_t size = write(STDOUT_FILENO, data, count);
        if (size < 0 && errno == EINTR) continue;
        if (size <= 0) return -1;
        data += size;
        count -= (size_t)size;
    }
    return 0;
}

static int watch_udp(udp_client_t *client) {
    unsigned long long offset = 0;
    int status = udp_request(client, "WATCH", "READY", 0);
    while (status > 0) {
        char command[64];
        snprintf(command, sizeof(command), "READ %u %llu", client->token, offset);
        status = udp_request(client, command, "DATA", offset);
        if (status <= 0) break;
        const char *data = strchr(client->reply, '\n');
        if (!data || !data[1]) return 1;
        ++data;
        size_t count = strlen(data);
        if (print_log(data, count) < 0) return 1;
        offset += count;
    }
    return status < 0;
}

int main(int argc, char *argv[]) {
    if (argc == 4 && !strcmp(argv[1], "--udp")) {
        udp_client_t client;
        if (udp_open(&client, argv[2], argv[3]) < 0) return 1;
        int result = watch_udp(&client);
        udp_close(&client);
        return result;
    }
    if (argc != 3 || !strcmp(argv[1], "--udp")) {
        dprintf(STDERR_FILENO, "Использование: %s [--udp] IP PORT\n", argv[0]);
        return 1;
    }
    int fd = net_connect(argv[1], argv[2], SOCK_STREAM);
    if (fd < 0) {
        perror("Подключение наблюдателя");
        return 1;
    }
    if (tcp_write(fd, "WATCH\n", 6) != 0) {
        perror("Запрос наблюдателя");
        close(fd);
        return 1;
    }
    char buffer[8192];
    int result = 0;
    for (;;) {
        ssize_t count = read(fd, buffer, sizeof(buffer));
        if (count < 0 && errno == EINTR) continue;
        if (count <= 0) {
            if (count < 0) {
                perror("Чтение журнала");
                result = 1;
            }
            break;
        }
        if (print_log(buffer, (size_t)count) != 0) {
            result = 1;
            break;
        }
    }
    close(fd);
    return result;
}
