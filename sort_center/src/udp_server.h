#ifndef UDP_SERVER_H
#define UDP_SERVER_H

#include "center.h"

typedef struct udp_server udp_server_t;

udp_server_t *udp_server_open(const sim_config_t *cfg);
void udp_server_wait(udp_server_t *server);
int udp_server_step(udp_server_t *server, sort_center_t *c, uint32_t now);
void udp_server_finish(udp_server_t *server, sort_center_t *c);
void udp_server_close(udp_server_t *server);

#endif
