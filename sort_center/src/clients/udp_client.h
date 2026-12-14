#ifndef UDP_CLIENT_H
#define UDP_CLIENT_H

#include "net.h"

typedef struct {
    int fd;
    unsigned token;
    char reply[UDP_PACKET_SIZE + 1];
} udp_client_t;

int udp_open(udp_client_t *client, const char *ip, const char *port);
// 1 при нужном ответе, 0 при завершении, -1 при ошибке
int udp_request(udp_client_t *client, const char *request, const char *expected,
                unsigned long long number);
int udp_pause(udp_client_t *client, uint64_t ms, unsigned seq);
void udp_close(udp_client_t *client);

#endif
