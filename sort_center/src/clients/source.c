#define _POSIX_C_SOURCE 200809L
#include "udp_client.h"
#include <stdbool.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct {
    unsigned destinations, min, max, delay, seed;
} source_config_t;

static int parse_settings(const char *text, source_config_t *cfg) {
    unsigned long long seed;
    if (sscanf(text, "%3u %7u %7u %5u %10llu", &cfg->destinations, &cfg->min, &cfg->max,
               &cfg->delay, &seed) != 5 || !cfg->destinations || cfg->destinations > 100 ||
        !cfg->min || cfg->max < cfg->min || cfg->max > 1000000 ||
        !cfg->delay || cfg->delay > 60000 || seed > UINT32_MAX) return -1;
    cfg->seed = (unsigned)seed;
    return 0;
}

static uint64_t arrival_delay(source_config_t *cfg) {
    unsigned interval = cfg->min + (unsigned)rand_r(&cfg->seed) % (cfg->max - cfg->min + 1);
    return (uint64_t)cfg->delay * interval;
}

static int pause_arrival(int fd, uint64_t ms) {
    // Если сервер завершится во время паузы, poll заметит закрытие сокета
    struct pollfd socket = {.fd = fd, .events = POLLIN};
    while (ms) {
        int part = ms > INT_MAX ? INT_MAX : (int)ms;
        int result = poll(&socket, 1, part);
        if (result < 0 && errno == EINTR) continue;
        if (result) return result;
        ms -= (unsigned)part;
    }
    return 0;
}

static int run_source(FILE *input, unsigned line) {
    int fd = fileno(input);
    char buffer[128], command[32];
    int length = snprintf(command, sizeof(command), "SOURCE %u\n", line);
    if (tcp_write(fd, command, (size_t)length) != 0 || !fgets(buffer, sizeof(buffer), input))
        return 1;
    source_config_t cfg;
    if (strncmp(buffer, "READY ", 6) || parse_settings(buffer + 6, &cfg) != 0) {
        dprintf(STDERR_FILENO, "Сервер не принял источник: %s", buffer);
        return 1;
    }
    dprintf(STDOUT_FILENO, "Источник линии %u подключён\n", line);
    for (;;) {
        uint64_t delay = arrival_delay(&cfg);
        int ready = pause_arrival(fd, delay);
        if (ready < 0) return 1;
        if (!ready) {
            unsigned direction = 1 + (unsigned)rand_r(&cfg.seed) % cfg.destinations;
            length = snprintf(command, sizeof(command), "ADD %u\n", direction);
            if (tcp_write(fd, command, (size_t)length) != 0 && errno != EPIPE && errno != ECONNRESET)
                return 1;
        }

        if (!fgets(buffer, sizeof(buffer), input)) {
            if (ferror(input)) return 1;
            dprintf(STDOUT_FILENO, "Линия %u: соединение закрыто\n", line);
            return 0;
        }
        if (strcmp(buffer, "DONE\n") == 0) {
            dprintf(STDOUT_FILENO, "Линия %u: подача завершена\n", line);
            return 0;
        }
        unsigned long long id;
        if (sscanf(buffer, "ACCEPT %10llu", &id) != 1 || !id || id > UINT32_MAX) {
            dprintf(STDERR_FILENO, "Линия %u: %s", line, buffer);
            return 1;
        }
        dprintf(STDOUT_FILENO, "Линия %u: сервер принял посылку #%03llu\n", line, id);
    }
}

static int run_udp_source(udp_client_t *client, unsigned line) {
    char command[64];
    snprintf(command, sizeof(command), "SOURCE %u", line);
    int status = udp_request(client, command, "READY", 0);
    if (status <= 0) return status < 0;

    source_config_t cfg;
    const char *settings = strchr(client->reply + 6, ' ');
    if (!settings || parse_settings(settings, &cfg) != 0) {
        dprintf(STDERR_FILENO, "Неверные параметры линии %u\n", line);
        return 1;
    }
    dprintf(STDOUT_FILENO, "Источник линии %u подключён по UDP\n", line);
    for (unsigned seq = 1; ; ++seq) {
        status = udp_pause(client, arrival_delay(&cfg), seq);
        if (status <= 0) break;
        unsigned direction = 1 + (unsigned)rand_r(&cfg.seed) % cfg.destinations;
        snprintf(command, sizeof(command), "ADD %u %u %u", client->token, seq, direction);
        status = udp_request(client, command, "ACCEPT", seq);
        if (status <= 0) break;
        unsigned long long id;
        if (sscanf(client->reply, "ACCEPT %*u %*u %10llu", &id) != 1 || !id || id > UINT32_MAX)
            return 1;
        dprintf(STDOUT_FILENO, "Линия %u: сервер принял посылку #%03llu, направление %u\n",
                line, id, direction);
    }
    if (status < 0) return 1;
    dprintf(STDOUT_FILENO, "Линия %u: подача завершена\n", line);
    return 0;
}

int main(int argc, char *argv[]) {
    bool udp = argc > 1 && !strcmp(argv[1], "--udp");
    if (udp) {
        argv[1] = argv[0];
        ++argv;
        --argc;
    }
    char *end;
    unsigned long line = argc == 4 ? strtoul(argv[3], &end, 10) : 0;
    if (argc != 4 || *argv[3] < '0' || *argv[3] > '9' || *end || !line || line > 100) {
        dprintf(STDERR_FILENO, "Использование: %s [--udp] IP PORT LINE (нумерация с 1)\n", argv[0]);
        return 1;
    }
    if (udp) {
        udp_client_t client;
        if (udp_open(&client, argv[1], argv[2]) < 0) return 1;
        int result = run_udp_source(&client, (unsigned)line);
        udp_close(&client);
        return result;
    }
    int fd = net_connect(argv[1], argv[2], SOCK_STREAM);
    if (fd < 0) {
        perror("Подключение источника");
        return 1;
    }
    FILE *input = fdopen(fd, "r");
    if (!input) {
        perror("fdopen");
        close(fd);
        return 1;
    }
    setvbuf(input, NULL, _IONBF, 0);
    int result = run_source(input, (unsigned)line);
    fclose(input);
    return result;
}
