#define _GNU_SOURCE
#include "udp_server.h"
#include "io_logger.h"
#include "net.h"
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define MAX_OBSERVERS 32

typedef struct {
    struct sockaddr_in address;
    unsigned token;             // Ноль у свободной записи
    unsigned line;              // Ноль у наблюдателя
    uint64_t last_seen;
    uint64_t offset;            // Сколько байтов уже получил наблюдатель
    uint32_t last_seq, last_id; // Для повтора потерянного подтверждения
    unsigned last_direction;
    bool waiting;
} client_t;

struct udp_server {
    int fd;
    unsigned next_token, sources;
    bool started, finishing;
    client_t clients[MAX_LINES + MAX_OBSERVERS];
};

udp_server_t *udp_server_open(const sim_config_t *cfg) {
    struct sockaddr_in address;
    if (net_address(cfg->address, cfg->port, &address) != 0) return NULL;
    udp_server_t *server = calloc(1, sizeof(*server));
    if (!server) return NULL;
    server->fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    int enabled = 1;
    if (server->fd < 0 ||
        setsockopt(server->fd, IPPROTO_IP, IP_PKTINFO, &enabled, sizeof(enabled)) != 0 ||
        bind(server->fd, (struct sockaddr *)&address, sizeof(address)) != 0) {
        int error = errno;
        udp_server_close(server);
        errno = error;
        return NULL;
    }
    server->next_token = (unsigned)time_ms() + (unsigned)getpid();
    return server;
}

void udp_server_close(udp_server_t *server) {
    if (!server) return;
    if (server->fd >= 0) close(server->fd);
    free(server);
}

static bool same_address(const struct sockaddr_in *a, const struct sockaddr_in *b) {
    return a->sin_port == b->sin_port && a->sin_addr.s_addr == b->sin_addr.s_addr;
}

static void disconnect(udp_server_t *server, client_t *client, uint32_t now, const char *reason) {
    if (client->line) --server->sources;
    // После итоговой статистики файл уже не меняется
    if (!server->finishing) {
        if (client->line)
            log_event(now, "SOURCE_DISCONNECT", "Линия %u отключена (%s)", client->line, reason);
        else
            log_event(now, "WATCH_END", "Наблюдатель %u отключён (%s)", client->token, reason);
    }
    client->token = 0;
}

static client_t *register_client(udp_server_t *server, const struct sockaddr_in *from,
                                 unsigned line, const sim_config_t *cfg, uint32_t now) {
    // За каждой линией закреплена своя запись, остальные отведены наблюдателям
    client_t *slot = NULL;
    if (line) {
        slot = &server->clients[line - 1];
        // После первого ADD повторная регистрация с того же порта может быть новым процессом
        if (slot->token && (slot->last_seq || !same_address(from, &slot->address))) return NULL;
    } else {
        for (unsigned i = MAX_LINES; i < MAX_LINES + MAX_OBSERVERS; ++i) {
            client_t *client = &server->clients[i];
            if (client->token && same_address(from, &client->address)) return client;
            if (!client->token && !slot) slot = client;
        }
    }
    // В конце работы повторяем потерянный READY только для уже зарегистрированных клиентов
    if (!slot || slot->token) return slot;
    if (server->finishing) return NULL;
    if (++server->next_token == 0) ++server->next_token;
    *slot = (client_t){.address = *from, .line = line, .token = server->next_token};
    if (line) {
        ++server->sources;
        log_event(now, "SOURCE_CONNECT", "Подключён источник линии %u (%u из %u)",
                  line, server->sources, cfg->num_input_lines);
        if (!server->started && server->sources == cfg->num_input_lines) {
            server->started = true;
            log_event(now, "INPUT_READY", "Все линии подключены, начат приём посылок");
        }
    } else {
        log_event(now, "WATCH_START", "Подключён наблюдатель %u", slot->token);
    }
    return slot;
}

static int add_parcel(udp_server_t *server, client_t *client, sort_center_t *c, uint32_t now,
                      uint32_t seq, unsigned direction, char *reply) {
    unsigned token = client->token;
    // Сначала проверяем повтор, даже если лимит посылок уже достигнут
    if (seq == client->last_seq) {
        if (direction != client->last_direction)
            return snprintf(reply, UDP_PACKET_SIZE, "ERROR %u Другое направление у повтора", token);
        return snprintf(reply, UDP_PACKET_SIZE, "ACCEPT %u %u %u", token, seq, client->last_id);
    }
    if (seq < client->last_seq) return 0;
    if (seq != client->last_seq + 1) return snprintf(reply, UDP_PACKET_SIZE, "ERROR %u Пропущен номер запроса", token);
    if (server->finishing || input_complete(c)) return snprintf(reply, UDP_PACKET_SIZE, "DONE %u", token);

    uint32_t id = 0;
    if (server->started) {
        center_lock(c);
        int result = c->stop ? 0 : try_accept_parcel(c, client->line - 1, direction - 1, now,
                                                    &client->waiting, &id);
        center_unlock(c);
        if (result != 0) return -1;
    }
    if (!id) return snprintf(reply, UDP_PACKET_SIZE, "WAIT %u %u", token, seq);
    client->last_seq = seq;
    client->last_id = id;
    client->last_direction = direction;
    client->waiting = false;
    return snprintf(reply, UDP_PACKET_SIZE, "ACCEPT %u %u %u", token, seq, id);
}

static int read_log(client_t *client, unsigned long long offset, bool finishing, char *reply) {
    unsigned token = client->token;
    int header = snprintf(reply, UDP_PACKET_SIZE, "DATA %u %llu\n", token, offset);
    if (header < 0 || header >= UDP_PACKET_SIZE) return -1;
    ssize_t size = pread(logger_get_log_fd(), reply + header, UDP_PACKET_SIZE - (size_t)header, (off_t)offset);
    if (size > 0) {
        // Пока клиент дочитывает журнал, даём ему время запросить следующий блок
        if (offset > client->offset) {
            client->offset = offset;
            client->last_seen = time_ms();
        }
        return header + (int)size;
    }
    if (size < 0 && errno != EINTR) return snprintf(reply, UDP_PACKET_SIZE, "ERROR %u Не удалось прочитать журнал", token);
    if (size == 0 && finishing) return snprintf(reply, UDP_PACKET_SIZE, "DONE %u", token);
    return snprintf(reply, UDP_PACKET_SIZE, "WAIT %u %llu", token, offset);
}

// Команда содержит слово и до трёх неотрицательных чисел
static int parse_args(char *command, unsigned long long args[3]) {
    char *p = strchr(command, ' ');
    if (!p) return 0;
    *p++ = '\0';
    int count = 0;
    for (;;) {
        if (count == 3 || *p < '0' || *p > '9') return -1;
        errno = 0;
        args[count++] = strtoull(p, &p, 10);
        if (errno) return -1;
        if (!*p) return count;
        if (*p++ != ' ') return -1;
    }
}

static int handle_request(udp_server_t *server, sort_center_t *c, uint32_t now,
                          const struct sockaddr_in *from, char *command, char *reply) {
    const sim_config_t *cfg = &c->cfg;
    unsigned long long args[3] = {0};
    int count = parse_args(command, args);
    if ((count == 0 && !strcmp(command, "WATCH")) ||
        (count == 1 && !strcmp(command, "SOURCE") && args[0] && args[0] <= cfg->num_input_lines)) {
        unsigned line = (unsigned)args[0];
        client_t *client = register_client(server, from, line, cfg, now);
        if (!client)
            return snprintf(reply, UDP_PACKET_SIZE, "%s", server->finishing ? "ERROR 0 Центр уже завершил работу" : "BUSY");
        if (!server->finishing) client->last_seen = time_ms();
        if (!line) return snprintf(reply, UDP_PACKET_SIZE, "READY %u", client->token);
        return snprintf(reply, UDP_PACKET_SIZE, "READY %u %u %u %u %u %u", client->token, cfg->num_destinations,
                       cfg->arrival_interval_min, cfg->arrival_interval_max,
                       cfg->step_delay_ms ? cfg->step_delay_ms : 1, cfg->random_seed + line - 1);
    }

    client_t *client = NULL;
    if (count > 0 && args[0]) {
        for (unsigned i = 0; i < MAX_LINES + MAX_OBSERVERS; ++i) {
            client_t *current = &server->clients[i];
            if (current->token == args[0] && same_address(from, &current->address)) {
                client = current;
                break;
            }
        }
    }
    if (count == 1 && !strcmp(command, "BYE")) {
        if (client) disconnect(server, client, now, "BYE");
        return 0;
    }
    if (!client) {
        if (!strcmp(command, "SOURCE") || !strcmp(command, "WATCH") || count < 1)
            return snprintf(reply, UDP_PACKET_SIZE, "ERROR 0 Неверная команда или линия");
        return snprintf(reply, UDP_PACKET_SIZE, "ERROR %llu Неизвестная сессия", args[0]);
    }
    if (!server->finishing) client->last_seen = time_ms();
    if (server->finishing && c->failed && client->line)
        return snprintf(reply, UDP_PACKET_SIZE, "ERROR %u Центр остановлен с ошибкой", client->token);
    if (client->line && count == 2 && !strcmp(command, "PING")) {
        if (args[1] != client->last_seq + 1) return 0;
        if (server->finishing || input_complete(c))
            return snprintf(reply, UDP_PACKET_SIZE, "DONE %u", client->token);
        return snprintf(reply, UDP_PACKET_SIZE, "PONG %u %llu", client->token, args[1]);
    }
    if (client->line && count == 3 && !strcmp(command, "ADD") &&
        args[1] && args[1] <= UINT32_MAX && args[2] && args[2] <= cfg->num_destinations)
        return add_parcel(server, client, c, now, (uint32_t)args[1], (unsigned)args[2], reply);
    if (!client->line && count == 2 && !strcmp(command, "READ") && args[1] <= INT64_MAX)
        return read_log(client, args[1], server->finishing, reply);
    return snprintf(reply, UDP_PACKET_SIZE, "ERROR %u Неверная команда или параметры", client->token);
}

void udp_server_wait(udp_server_t *server) {
    struct pollfd socket = {.fd = server->fd, .events = POLLIN};
    poll(&socket, 1, server->finishing ? 20 : 2);
}

int udp_server_step(udp_server_t *server, sort_center_t *c, uint32_t now) {
    uint64_t ms = time_ms();
    for (unsigned i = 0; i < MAX_LINES + MAX_OBSERVERS; ++i) {
        client_t *client = &server->clients[i];
        if (client->token && ms - client->last_seen >= UDP_TIMEOUT_MS)
            disconnect(server, client, now, "тайм-аут");
    }

    // Ограничиваем число запросов за шаг, чтобы успевать запускать и собирать процессы
    for (unsigned i = 0; i < 128; ++i) {
        struct sockaddr_in from;
        char command[96], reply[UDP_PACKET_SIZE];
        struct iovec data = {.iov_base = command, .iov_len = sizeof(command)};
        union {
            struct cmsghdr align;
            char bytes[CMSG_SPACE(sizeof(struct in_pktinfo))];
        } control = {0};
        struct msghdr msg = {
            .msg_name = &from, .msg_namelen = sizeof(from),
            .msg_iov = &data, .msg_iovlen = 1,
            .msg_control = control.bytes, .msg_controllen = sizeof(control.bytes)
        };
        ssize_t n = recvmsg(server->fd, &msg, MSG_TRUNC);
        if (n < 0) {
            if (errno == EAGAIN || errno == EINTR) break;
            if (errno == ECONNREFUSED || errno == ENETUNREACH || errno == EHOSTUNREACH) continue;
            return -1;
        }
        if (!n || (size_t)n >= sizeof(command) || memchr(command, '\0', (size_t)n)) continue;
        if (command[n - 1] == '\n') --n;
        command[n] = '\0';
        int size = handle_request(server, c, now, &from, command, reply);
        if (size < 0) return -1;
        if (!size) continue;
        // IP_PKTINFO сохраняет локальный IP запроса для ответа при привязке к 0.0.0.0
        data.iov_base = reply;
        data.iov_len = (size_t)size;
        sendmsg(server->fd, &msg, 0);
    }
    return 0;
}

void udp_server_finish(udp_server_t *server, sort_center_t *c) {
    server->finishing = true;
    uint64_t ms = time_ms();
    for (unsigned i = 0; i < MAX_LINES + MAX_OBSERVERS; ++i)
        server->clients[i].last_seen = ms;

    // Ждём BYE, при обрыве связи запись освободится по тайм-ауту
    for (;;) {
        unsigned active = 0;
        for (unsigned i = 0; i < MAX_LINES + MAX_OBSERVERS; ++i)
            if (server->clients[i].token) ++active;
        if (!active) break;
        udp_server_wait(server);
        if (udp_server_step(server, c, 0) != 0) break;
    }
}
