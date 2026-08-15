#define _GNU_SOURCE
#include "chat.h"
#include "chat_client.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/socket.h>
#include <netdb.h>
#include <poll.h>
#include <ctype.h>

struct chat_client {
	int socket;
	char *in_buffer;
	size_t in_buffer_size;
	size_t in_buffer_capacity;
	char *out_buffer;
	size_t out_buffer_size;
	size_t out_buffer_capacity;
	struct chat_message **msg_queue;
	size_t msg_queue_size;
	size_t msg_queue_capacity;
};

static void append_buffer(char **buf, size_t *size, size_t *cap, const char *data, size_t len) {
	if (*size + len > *cap) {
		*cap = (*cap == 0) ? 1024 : (*cap) * 2;
		while (*size + len > *cap) *cap *= 2;
		*buf = realloc(*buf, *cap);
	}
	memcpy(*buf + *size, data, len);
	*size += len;
}

struct chat_client *chat_client_new(const char *name) {
	(void)name;
	struct chat_client *client = calloc(1, sizeof(*client));
	client->socket = -1;
	return client;
}

void chat_client_delete(struct chat_client *client) {
	if (client->socket >= 0) close(client->socket);
	free(client->in_buffer);
	free(client->out_buffer);
	for (size_t i = 0; i < client->msg_queue_size; i++) {
		chat_message_delete(client->msg_queue[i]);
	}
	free(client->msg_queue);
	free(client);
}

int chat_client_connect(struct chat_client *client, const char *addr) {
	if (client->socket >= 0) return CHAT_ERR_ALREADY_STARTED;

	const char *last_colon = strrchr(addr, ':');
	if (!last_colon) return CHAT_ERR_NO_ADDR;
	
	size_t host_len = last_colon - addr;
	char *host = malloc(host_len + 1);
	strncpy(host, addr, host_len);
	host[host_len] = '\0';
	const char *port = last_colon + 1;

	struct addrinfo hints = {0}, *res;
	hints.ai_family = AF_INET;
	hints.ai_socktype = SOCK_STREAM;

	if (getaddrinfo(host, port, &hints, &res) != 0) {
		free(host);
		return CHAT_ERR_NO_ADDR;
	}
	free(host);

	int sock = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
	if (sock < 0) {
		freeaddrinfo(res);
		return CHAT_ERR_SYS;
	}

	if (connect(sock, res->ai_addr, res->ai_addrlen) < 0) {
		close(sock);
		freeaddrinfo(res);
		return CHAT_ERR_SYS;
	}
	freeaddrinfo(res);

	int flags = fcntl(sock, F_GETFL, 0);
	fcntl(sock, F_SETFL, flags | O_NONBLOCK);
	client->socket = sock;

	return 0;
}

static void parse_client_buffer(struct chat_client *client) {
	char *p = client->in_buffer;
	char *start = client->in_buffer;
	while (p < client->in_buffer + client->in_buffer_size) {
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
				client->msg_queue = realloc(client->msg_queue, (client->msg_queue_size + 1) * sizeof(*client->msg_queue));
				client->msg_queue[client->msg_queue_size++] = msg;
			}
			start = p + 1;
		}
		p++;
	}
	size_t remaining = (client->in_buffer + client->in_buffer_size) - start;
	memmove(client->in_buffer, start, remaining);
	client->in_buffer_size = remaining;
}

struct chat_message *chat_client_pop_next(struct chat_client *client) {
	if (client->msg_queue_size == 0) return NULL;
	struct chat_message *msg = client->msg_queue[0];
	client->msg_queue_size--;
	memmove(client->msg_queue, client->msg_queue + 1, client->msg_queue_size * sizeof(*client->msg_queue));
	return msg;
}

int chat_client_update(struct chat_client *client, double timeout) {
	if (client->socket < 0) return CHAT_ERR_NOT_STARTED;

	struct pollfd pfd;
	pfd.fd = client->socket;
	pfd.events = chat_events_to_poll_events(CHAT_EVENT_INPUT | (client->out_buffer_size > 0 ? CHAT_EVENT_OUTPUT : 0));
	pfd.revents = 0;

	int ms = timeout < 0 ? -1 : (int)(timeout * 1000);
	int rc = poll(&pfd, 1, ms);
	if (rc == 0) return CHAT_ERR_TIMEOUT;
	if (rc < 0) return CHAT_ERR_SYS;

	if (pfd.revents & POLLOUT) {
		while (client->out_buffer_size > 0) {
			ssize_t sent = send(client->socket, client->out_buffer, client->out_buffer_size, 0);
			if (sent > 0) {
				client->out_buffer_size -= sent;
				memmove(client->out_buffer, client->out_buffer + sent, client->out_buffer_size);
			} else if (sent < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
				break;
			} else {
				close(client->socket);
				client->socket = -1;
				return CHAT_ERR_SYS;
			}
		}
	}

	if (pfd.revents & POLLIN) {
		char tmp[4096];
		while (1) {
			ssize_t recvd = recv(client->socket, tmp, sizeof(tmp), 0);
			if (recvd > 0) {
				append_buffer(&client->in_buffer, &client->in_buffer_size, &client->in_buffer_capacity, tmp, recvd);
				parse_client_buffer(client);
			} else if (recvd == 0 || (recvd < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
				close(client->socket);
				client->socket = -1;
				return 0;
			} else {
				break;
			}
		}
	}
	return 0;
}

int chat_client_get_descriptor(const struct chat_client *client) {
	return client->socket;
}

int chat_client_get_events(const struct chat_client *client) {
	if (client->socket < 0) return 0;
	int mask = CHAT_EVENT_INPUT;
	if (client->out_buffer_size > 0) mask |= CHAT_EVENT_OUTPUT;
	return mask;
}

int chat_client_feed(struct chat_client *client, const char *msg, uint32_t msg_size) {
	if (client->socket < 0) return CHAT_ERR_NOT_STARTED;
	append_buffer(&client->out_buffer, &client->out_buffer_size, &client->out_buffer_capacity, msg, msg_size);
	return 0;
}