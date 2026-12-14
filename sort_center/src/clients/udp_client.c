#define _POSIX_C_SOURCE 200809L
#include "udp_client.h"
#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

static volatile sig_atomic_t stopped;

static void stop_client(int signal_number) {
    (void)signal_number;
    stopped = 1;
}

int udp_open(udp_client_t *client, const char *ip, const char *port) {
    struct sigaction action = {.sa_handler = stop_client};
    sigemptyset(&action.sa_mask);
    sigaction(SIGINT, &action, NULL);
    sigaction(SIGTERM, &action, NULL);
    client->token = 0;
    client->fd = net_connect(ip, port, SOCK_DGRAM);
    if (client->fd < 0) perror("Сокет UDP");
    return client->fd;
}

void udp_close(udp_client_t *client) {
    if (client->token) {
        char command[32];
        int n = snprintf(command, sizeof(command), "BYE %u", client->token);
        send(client->fd, command, (size_t)n, 0);
    }
    close(client->fd);
}

int udp_request(udp_client_t *client, const char *request, const char *expected,
                unsigned long long number) {
    struct pollfd socket = {.fd = client->fd, .events = POLLIN};
    // WAIT означает, что сервер на связи, но запрос пока нельзя выполнить
    uint64_t start = time_ms();
    uint64_t deadline = start + 2 * UDP_TIMEOUT_MS;
    uint64_t next_send = 0;
    while (!stopped) {
        uint64_t now = time_ms();
        if (now >= deadline) {
            dprintf(STDERR_FILENO, "Сервер не отвечает\n");
            return -1;
        }
        if (now >= next_send) {
            if (send(client->fd, request, strlen(request), 0) < 0 && errno != EINTR) {
                perror("Отправка запроса");
                return -1;
            }
            next_send = now + 150;
        }
        int ready = poll(&socket, 1, (int)(next_send - now));
        if (ready == 0 || (ready < 0 && errno == EINTR)) continue;
        if (ready < 0) {
            perror("poll");
            return -1;
        }
        char *reply = client->reply;
        ssize_t size = recv(client->fd, reply, UDP_PACKET_SIZE, MSG_TRUNC);
        if (size < 0) {
            if (errno == EINTR || (!client->token && errno == ECONNREFUSED)) continue;
            perror("Получение ответа");
            return -1;
        }
        if (size > UDP_PACKET_SIZE || memchr(reply, '\0', (size_t)size)) continue;
        reply[size] = '\0';
        if (!client->token && !strcmp(reply, "BUSY")) {
            // При аварийном выходе старого источника сервер ещё ждёт его BYE
            if (time_ms() - start >= UDP_TIMEOUT_MS + 500) {
                dprintf(STDERR_FILENO, "Линия занята или нет места для наблюдателя\n");
                return -1;
            }
            continue;
        }

        char command[16];
        unsigned long long token, seq;
        int fields = sscanf(reply, "%15s %10llu %19llu", command, &token, &seq);
        if (fields < 2 || token > UINT32_MAX) continue;
        if (!client->token && !strcmp(command, "READY") && token) {
            client->token = (unsigned)token;
            return 1;
        }
        if (token != client->token) continue;
        if (!strcmp(command, "ERROR")) {
            dprintf(STDERR_FILENO, "%s\n", reply);
            return -1;
        }
        if (!client->token) continue;
        if (!strcmp(command, "DONE")) return 0;
        // Отбрасываем запоздалые ответы на предыдущие запросы
        if (fields != 3 || seq != number) continue;
        if (!strcmp(command, expected)) return 1;
        if (!strcmp(command, "WAIT")) {
            deadline = time_ms() + 2 * UDP_TIMEOUT_MS;
            next_send = time_ms() + 10;
        }
    }
    return 0;
}

int udp_pause(udp_client_t *client, uint64_t ms, unsigned seq) {
    char ping[32];
    snprintf(ping, sizeof(ping), "PING %u %u", client->token, seq);
    uint64_t end = time_ms() + ms;
    while (!stopped) {
        uint64_t now = time_ms();
        if (now >= end) return 1;
        int part = end - now > 250 ? 250 : (int)(end - now);
        poll(NULL, 0, part);
        if (time_ms() < end) {
            int result = udp_request(client, ping, "PONG", seq);
            if (result <= 0) return result;
        }
    }
    return 0;
}
