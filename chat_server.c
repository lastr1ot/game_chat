#define _GNU_SOURCE
#include "chat.h"
#include "chat_server.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <sys/epoll.h>
#include <ctype.h>
#include <stdio.h>      // <-- Исправление 1: для snprintf

struct chat_peer {
	int socket;
	char *in_buffer;
	size_t in_buffer_size;
	size_t in_buffer_capacity;
	char *out_buffer;
	size_t out_buffer_size;
	size_t out_buffer_capacity;
};

struct chat_server {
	int socket;
	int epoll_fd;
	struct chat_peer **peers;
	size_t peer_count;
	size_t peer_capacity;
	struct chat_message **msg_queue;
	size_t msg_queue_size;
	size_t msg_queue_capacity;
};

static void append_buffer(char **buf, size_t *size, size_t *cap, const char *data, size_t len) {
	if (*size + len > *cap) {
		*cap = (*cap == 0) ? 4096 : (*cap) * 2;
		while (*size + len > *cap) *cap *= 2;
		*buf = realloc(*buf, *cap);
	}
	memcpy(*buf + *size, data, len);
	*size += len;
}

static void broadcast_message(struct chat_server *server, struct chat_peer *sender, const char *data) {
	for (size_t i = 0; i < server->peer_count; i++) {
		struct chat_peer *peer = server->peers[i];
		if (!peer) continue;
		if (sender && peer == sender) continue;

		int len = strlen(data) + 1;
		char *msg = malloc(len + 1);
		snprintf(msg, len + 1, "%s\n", data);
		append_buffer(&peer->out_buffer, &peer->out_buffer_size, &peer->out_buffer_capacity, msg, len);
		free(msg);
	}
}

static void process_buffer(char *buf, size_t *size, struct chat_server *server, struct chat_peer *sender) {
	char *p = buf;
	char *start = buf;
	while (p < buf + *size) {
		if (*p == '\n') {
			*p = '\0';
			char *s = start;
			while (*s && isspace((unsigned char)*s)) s++;
			char *e = p - 1;
			while (e >= s && isspace((unsigned char)*e)) {
				*e = '\0';
				e--;
			}
			if (s <= e && *s != '\0') {
				struct chat_message *msg = calloc(1, sizeof(*msg));
				msg->data = strdup(s);
				server->msg_queue = realloc(server->msg_queue, (server->msg_queue_size + 1) * sizeof(*server->msg_queue));
				server->msg_queue[server->msg_queue_size++] = msg;
				broadcast_message(server, sender, msg->data);
			}
			start = p + 1;
		}
		p++;
	}
	size_t remaining = (buf + *size) - start;
	memmove(buf, start, remaining);
	*size = remaining;
}

struct chat_server *chat_server_new(void) {
	struct chat_server *server = calloc(1, sizeof(*server));
	server->socket = -1;
	server->epoll_fd = -1;
	return server;
}

void chat_server_delete(struct chat_server *server) {
	if (server->socket >= 0) close(server->socket);
	if (server->epoll_fd >= 0) close(server->epoll_fd);
	
	for (size_t i = 0; i < server->peer_count; i++) {
		struct chat_peer *p = server->peers[i];
		if (p) {
			close(p->socket);
			free(p->in_buffer);
			free(p->out_buffer);
			free(p);
		}
	}
	free(server->peers);
	
	for (size_t i = 0; i < server->msg_queue_size; i++) {
		chat_message_delete(server->msg_queue[i]);
	}
	free(server->msg_queue);
	free(server);
}

int chat_server_listen(struct chat_server *server, uint16_t port) {
	server->socket = socket(AF_INET, SOCK_STREAM, 0);
	if (server->socket < 0) return CHAT_ERR_SYS;

	int opt = 1;
	setsockopt(server->socket, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

	struct sockaddr_in addr;
	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_port = htons(port);
	addr.sin_addr.s_addr = htonl(INADDR_ANY);

	if (bind(server->socket, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
		close(server->socket);
		server->socket = -1;
		return CHAT_ERR_PORT_BUSY;
	}

	if (listen(server->socket, 128) < 0) {
		close(server->socket);
		server->socket = -1;
		return CHAT_ERR_SYS;
	}

	int flags = fcntl(server->socket, F_GETFL, 0);
	fcntl(server->socket, F_SETFL, flags | O_NONBLOCK);

	server->epoll_fd = epoll_create1(0);
	if (server->epoll_fd < 0) return CHAT_ERR_SYS;

	struct epoll_event ev;
	ev.events = EPOLLIN | EPOLLET;
	ev.data.ptr = (void *)(intptr_t)server->socket;
	epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, server->socket, &ev);

	return 0;
}

struct chat_message *chat_server_pop_next(struct chat_server *server) {
	if (server->msg_queue_size == 0) return NULL;
	struct chat_message *msg = server->msg_queue[0];
	server->msg_queue_size--;
	memmove(server->msg_queue, server->msg_queue + 1, server->msg_queue_size * sizeof(*server->msg_queue));
	return msg;
}

int chat_server_update(struct chat_server *server, double timeout) {
	if (server->socket < 0) return CHAT_ERR_NOT_STARTED;

	int ms = timeout < 0 ? -1 : (int)(timeout * 1000);
	struct epoll_event events[64];
	int nfds = epoll_wait(server->epoll_fd, events, 64, ms);
	
	if (nfds == 0) return CHAT_ERR_TIMEOUT;
	if (nfds < 0) return CHAT_ERR_SYS;

	// Массив для безопасного удаления пиров во время итерации
	bool *should_remove = calloc(server->peer_count, sizeof(bool));

	for (int i = 0; i < nfds; i++) {
		void *ptr = events[i].data.ptr;
		if (ptr == (void *)(intptr_t)server->socket) {
			while (1) {
				struct sockaddr_in addr;
				socklen_t addrlen = sizeof(addr);
				int client_sock = accept(server->socket, (struct sockaddr *)&addr, &addrlen);
				if (client_sock < 0) {
					if (errno == EAGAIN || errno == EWOULDBLOCK) break;
					free(should_remove);
					return CHAT_ERR_SYS;
				}
				int flags = fcntl(client_sock, F_GETFL, 0);
				fcntl(client_sock, F_SETFL, flags | O_NONBLOCK);

				struct chat_peer *peer = calloc(1, sizeof(*peer));
				peer->socket = client_sock;
				
				server->peers = realloc(server->peers, (server->peer_count + 1) * sizeof(*server->peers));
				server->peers[server->peer_count++] = peer;

				struct epoll_event ev;
				ev.events = EPOLLIN | EPOLLOUT | EPOLLET;
				ev.data.ptr = peer;
				epoll_ctl(server->epoll_fd, EPOLL_CTL_ADD, client_sock, &ev);
			}
		} else {
			struct chat_peer *peer = (struct chat_peer *)ptr;
			size_t p_idx = 0;
			while (p_idx < server->peer_count && server->peers[p_idx] != peer) p_idx++;
			if (p_idx >= server->peer_count) continue;

			if (events[i].events & (EPOLLERR | EPOLLHUP)) {
				should_remove[p_idx] = true;
				continue;
			}

			if (events[i].events & EPOLLIN) {
				char tmp[4096];
				while (1) {
					ssize_t recvd = recv(peer->socket, tmp, sizeof(tmp), 0);
					if (recvd > 0) {
						append_buffer(&peer->in_buffer, &peer->in_buffer_size, &peer->in_buffer_capacity, tmp, recvd);
						process_buffer(peer->in_buffer, &peer->in_buffer_size, server, peer);
					} else if (recvd == 0 || (recvd < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
						should_remove[p_idx] = true;
						break;
					} else {
						break;
					}
				}
			}

			if (events[i].events & EPOLLOUT) {
				while (peer->out_buffer_size > 0) {
					ssize_t sent = send(peer->socket, peer->out_buffer, peer->out_buffer_size, 0);
					if (sent > 0) {
						peer->out_buffer_size -= sent;
						memmove(peer->out_buffer, peer->out_buffer + sent, peer->out_buffer_size);
					} else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
						break;
					} else {
						should_remove[p_idx] = true;
						break;
					}
				}
			}
		}
	}

	// <-- ГЛАВНОЕ ИСПРАВЛЕНИЕ: Проактивная отправка данных всем, у кого они есть.
	// Это обходит ловушку EPOLLET, когда сокет всегда готов к записи, но событие не генерируется.
	for (size_t i = 0; i < server->peer_count; i++) {
		if (should_remove[i]) continue;
		struct chat_peer *peer = server->peers[i];
		if (!peer || peer->out_buffer_size == 0) continue;

		ssize_t sent = send(peer->socket, peer->out_buffer, peer->out_buffer_size, 0);
		if (sent > 0) {
			peer->out_buffer_size -= sent;
			memmove(peer->out_buffer, peer->out_buffer + sent, peer->out_buffer_size);
		} else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
			// Нормально, ждем следующего реального EPOLLOUT
		} else {
			should_remove[i] = true;
		}
	}

	// Очистка отключенных пиров
	size_t new_count = 0;
	for (size_t i = 0; i < server->peer_count; i++) {
		if (should_remove[i]) {
			struct chat_peer *peer = server->peers[i];
			epoll_ctl(server->epoll_fd, EPOLL_CTL_DEL, peer->socket, NULL);
			close(peer->socket);
			free(peer->in_buffer);
			free(peer->out_buffer);
			free(peer);
		} else {
			server->peers[new_count++] = server->peers[i];
		}
	}
	server->peer_count = new_count;
	free(should_remove);

	return 0;
}

int chat_server_get_descriptor(const struct chat_server *server) {
	return server->socket;
}

int chat_server_get_socket(const struct chat_server *server) {
	return server->socket;
}

int chat_server_get_events(const struct chat_server *server) {
	if (server->socket < 0) return 0;
	int mask = CHAT_EVENT_INPUT;
	for (size_t i = 0; i < server->peer_count; i++) {
		if (server->peers[i]->out_buffer_size > 0) {
			mask |= CHAT_EVENT_OUTPUT;
			break;
		}
	}
	return mask;
}

int chat_server_feed(struct chat_server *server, const char *msg, uint32_t msg_size) {
	(void)server;   // <-- Исправление 2: подавление предупреждений
	(void)msg;
	(void)msg_size;
	return CHAT_ERR_NOT_IMPLEMENTED;
}