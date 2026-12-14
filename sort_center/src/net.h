#ifndef NET_H
#define NET_H

#include <netinet/in.h>
#include <stddef.h>
#include <stdint.h>

#define UDP_PACKET_SIZE 1200
#define UDP_TIMEOUT_MS 2000

int net_address(const char *ip, const char *port, struct sockaddr_in *address);
int net_connect(const char *ip, const char *port, int type);
int tcp_write(int fd, const char *data, size_t size);
uint64_t time_ms(void);

#endif
