/*
 * Final Server Implementation
 * Complete hybrid protocol server with TCP message routing and UDP status monitoring
 * Includes admin UI for viewing status and broadcasting messages
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <time.h>

#define TCP_PORT 8888
#define UDP_PORT 8889
#define BUFFER_SIZE 1024
#define MAX_CLIENTS 10
#define MAX_CAMPUSES 20
#define MAX_ALIASES 5

// Structure to store campus authentication information
typedef struct {
    char canonical_name[50];  // The official name stored in client list
    char password[50];
    char aliases[MAX_ALIASES][50];  // Alternative names (Lahore, NU-LHR, etc.)
    int alias_count;
} CampusAuth;

// Structure to store client information
typedef struct {
    int socket_fd;
    char campus_name[50];
    char ip_address[20];
    int udp_port;  // Client's UDP listening port
    int is_active;
} CampusClient;

// Global client list and mutex
CampusClient g_clients[MAX_CLIENTS];
pthread_mutex_t g_clients_mutex = PTHREAD_MUTEX_INITIALIZER;

// Campus authentication database
CampusAuth g_campus_db[MAX_CAMPUSES];
int g_campus_db_size = 0;

// Initialize campus database with valid campus-password pairs
void init_campus_database() {
    // Lahore campus
    strcpy(g_campus_db[0].canonical_name, "Lahore");
    strcpy(g_campus_db[0].password, "NU-LHR-123");
    strcpy(g_campus_db[0].aliases[0], "Lahore");
    strcpy(g_campus_db[0].aliases[1], "NU-LHR");
    strcpy(g_campus_db[0].aliases[2], "NU-LHR-123");
    g_campus_db[0].alias_count = 3;
    
    // Karachi campus
    strcpy(g_campus_db[1].canonical_name, "Karachi");
    strcpy(g_campus_db[1].password, "NU-KHI-456");
    strcpy(g_campus_db[1].aliases[0], "Karachi");
    strcpy(g_campus_db[1].aliases[1], "NU-KHI");
    strcpy(g_campus_db[1].aliases[2], "NU-KHI-456");
    g_campus_db[1].alias_count = 3;
    
    // Islamabad campus
    strcpy(g_campus_db[2].canonical_name, "Islamabad");
    strcpy(g_campus_db[2].password, "NU-ISB-789");
    strcpy(g_campus_db[2].aliases[0], "Islamabad");
    strcpy(g_campus_db[2].aliases[1], "NU-ISB");
    strcpy(g_campus_db[2].aliases[2], "NU-ISB-789");
    g_campus_db[2].alias_count = 3;
    
    g_campus_db_size = 3;
}

// Find canonical campus name from any alias
// Returns canonical name if found, NULL otherwise
const char* find_canonical_name(const char *name) {
    for (int i = 0; i < g_campus_db_size; i++) {
        // Check if it matches canonical name
        if (strcmp(g_campus_db[i].canonical_name, name) == 0) {
            return g_campus_db[i].canonical_name;
        }
        // Check if it matches any alias
        for (int j = 0; j < g_campus_db[i].alias_count; j++) {
            if (strcmp(g_campus_db[i].aliases[j], name) == 0) {
                return g_campus_db[i].canonical_name;
            }
        }
    }
    return NULL;
}

// Validate campus name and password
// Returns 1 if valid, 0 otherwise
// If valid, sets canonical_name to the official campus name
int validate_campus_auth(const char *campus_name, const char *password, char *canonical_name, size_t canonical_len) {
    for (int i = 0; i < g_campus_db_size; i++) {
        // Check if campus name matches (canonical or alias)
        int name_matches = 0;
        if (strcmp(g_campus_db[i].canonical_name, campus_name) == 0) {
            name_matches = 1;
        } else {
            for (int j = 0; j < g_campus_db[i].alias_count; j++) {
                if (strcmp(g_campus_db[i].aliases[j], campus_name) == 0) {
                    name_matches = 1;
                    break;
                }
            }
        }
        
        // If name matches, check password
        if (name_matches && strcmp(g_campus_db[i].password, password) == 0) {
            strncpy(canonical_name, g_campus_db[i].canonical_name, canonical_len - 1);
            canonical_name[canonical_len - 1] = '\0';
            return 1;
        }
    }
    return 0;
}

// Global server sockets (for admin broadcast)
int g_udp_server_fd = -1;  // For receiving heartbeats
int g_udp_broadcast_fd = -1;  // Separate socket for sending broadcasts

// Structure to pass client information to handler thread
typedef struct {
    int socket_fd;
    struct sockaddr_in client_addr;
} client_info_t;

// Function to find a client by campus name (supports flexible matching)
// NOTE: Must be called with g_clients_mutex locked!
int find_client_by_name(const char *campus_name) {
    // First, find the canonical name for the given name (if it's an alias)
    const char *canonical = find_canonical_name(campus_name);
    const char *search_name = canonical ? canonical : campus_name;
    
    // Search for exact match with canonical name
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].is_active && 
            strcmp(g_clients[i].campus_name, search_name) == 0) {
            return i;
        }
    }
    
    // Also check if the input matches any alias of connected clients
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].is_active) {
            // Check if the input name matches any alias of this client's campus
            for (int j = 0; j < g_campus_db_size; j++) {
                if (strcmp(g_campus_db[j].canonical_name, g_clients[i].campus_name) == 0) {
                    // Check all aliases
                    for (int k = 0; k < g_campus_db[j].alias_count; k++) {
                        if (strcmp(g_campus_db[j].aliases[k], campus_name) == 0) {
                            return i;
                        }
                    }
                }
            }
        }
    }
    
    return -1;
}

// Function to add a client to the list
int add_client(int socket_fd, const char *campus_name, const char *ip_address, int udp_port) {
    pthread_mutex_lock(&g_clients_mutex);
    
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!g_clients[i].is_active) {
            g_clients[i].socket_fd = socket_fd;
            strncpy(g_clients[i].campus_name, campus_name, sizeof(g_clients[i].campus_name) - 1);
            strncpy(g_clients[i].ip_address, ip_address, sizeof(g_clients[i].ip_address) - 1);
            g_clients[i].udp_port = udp_port;
            g_clients[i].is_active = 1;
            pthread_mutex_unlock(&g_clients_mutex);
            return i;
        }
    }
    
    pthread_mutex_unlock(&g_clients_mutex);
    return -1;
}

// Function to remove a client from the list
void remove_client(int socket_fd) {
    pthread_mutex_lock(&g_clients_mutex);
    
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (g_clients[i].is_active && g_clients[i].socket_fd == socket_fd) {
            g_clients[i].is_active = 0;
            printf("Removed client: %s\n", g_clients[i].campus_name);
            break;
        }
    }
    
    pthread_mutex_unlock(&g_clients_mutex);
}

// Parse authentication message: "Campus:Name,Pass:Password,UDPPort:Port"
// Returns 1 if authentication is valid, 0 otherwise
// On success, sets campus_name to canonical name and extracts udp_port
int parse_auth(const char *message, char *campus_name, size_t name_len, int *udp_port) {
    if (strncmp(message, "Campus:", 7) != 0) {
        return 0;
    }
    
    const char *start = message + 7;
    const char *comma = strchr(start, ',');
    
    if (comma == NULL) {
        return 0;
    }
    
    // Extract campus name
    size_t len = comma - start;
    if (len >= name_len) {
        len = name_len - 1;
    }
    
    char input_campus_name[50];
    strncpy(input_campus_name, start, len);
    input_campus_name[len] = '\0';
    
    // Extract password
    const char *pass_start = comma + 1;
    if (strncmp(pass_start, "Pass:", 5) != 0) {
        return 0;
    }
    
    const char *password_start = pass_start + 5;
    const char *udp_start = strstr(password_start, ",UDPPort:");
    char password[50];
    
    if (udp_start != NULL) {
        size_t pass_len = udp_start - password_start;
        if (pass_len >= sizeof(password)) {
            pass_len = sizeof(password) - 1;
        }
        strncpy(password, password_start, pass_len);
        password[pass_len] = '\0';
        *udp_port = atoi(udp_start + 9);
    } else {
        // No UDPPort specified, use default
        strncpy(password, password_start, sizeof(password) - 1);
        password[sizeof(password) - 1] = '\0';
        *udp_port = 8890; // Default port for backward compatibility
    }
    
    // Validate campus name and password
    char canonical_name[50];
    if (!validate_campus_auth(input_campus_name, password, canonical_name, sizeof(canonical_name))) {
        return 0;  // Authentication failed
    }
    
    // Set the canonical name
    strncpy(campus_name, canonical_name, name_len - 1);
    campus_name[name_len - 1] = '\0';
    
    return 1;
}

// Parse message: "$send<Target><Department><Message>"
int parse_message(const char *message, char *target, char *dept, char *msg, 
                  size_t target_len, size_t dept_len, size_t msg_len) {
    if (strncmp(message, "$send<", 6) != 0) {
        return 0;
    }
    
    const char *ptr = message + 6;
    
    const char *target_end = strchr(ptr, '>');
    if (target_end == NULL) return 0;
    size_t target_size = target_end - ptr;
    if (target_size >= target_len) target_size = target_len - 1;
    strncpy(target, ptr, target_size);
    target[target_size] = '\0';
    ptr = target_end + 1;
    
    if (*ptr != '<') return 0;
    ptr++;
    const char *dept_end = strchr(ptr, '>');
    if (dept_end == NULL) return 0;
    size_t dept_size = dept_end - ptr;
    if (dept_size >= dept_len) dept_size = dept_len - 1;
    strncpy(dept, ptr, dept_size);
    dept[dept_size] = '\0';
    ptr = dept_end + 1;
    
    if (*ptr != '<') return 0;
    ptr++;
    const char *msg_end = strchr(ptr, '>');
    if (msg_end == NULL) return 0;
    size_t msg_size = msg_end - ptr;
    if (msg_size >= msg_len) msg_size = msg_len - 1;
    strncpy(msg, ptr, msg_size);
    msg[msg_size] = '\0';
    
    return 1;
}

// Structure to track last heartbeat log time per client
typedef struct {
    char ip_address[20];
    time_t last_log_time;
} HeartbeatLogEntry;

HeartbeatLogEntry heartbeat_logs[MAX_CLIENTS];
pthread_mutex_t heartbeat_log_mutex = PTHREAD_MUTEX_INITIALIZER;
int heartbeat_log_interval = 60; // Log each client's heartbeat at most once per 60 seconds

// UDP listener thread - handles heartbeat/status packets
void *udp_listener_thread(void *arg) {
    int udp_socket = *(int *)arg;
    char buffer[BUFFER_SIZE];
    struct sockaddr_in client_addr;
    socklen_t client_addr_len = sizeof(client_addr);
    time_t current_time;
    
    // Initialize heartbeat log entries
    for (int i = 0; i < MAX_CLIENTS; i++) {
        heartbeat_logs[i].ip_address[0] = '\0';
        heartbeat_logs[i].last_log_time = 0;
    }
    
    printf("UDP listener thread started on port %d\n", UDP_PORT);
    printf("(Heartbeat logging: once per client per %d seconds)\n", heartbeat_log_interval);
    
    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        int bytes_received = recvfrom(udp_socket, buffer, BUFFER_SIZE - 1, 0,
                                     (struct sockaddr *)&client_addr, &client_addr_len);
        
        if (bytes_received > 0) {
            buffer[bytes_received] = '\0';
            char client_ip[20];
            strcpy(client_ip, inet_ntoa(client_addr.sin_addr));
            
            // Check if we should log this heartbeat (throttle logging)
            time(&current_time);
            int should_log = 0;
            
            pthread_mutex_lock(&heartbeat_log_mutex);
            // Find existing entry or empty slot
            int log_index = -1;
            for (int i = 0; i < MAX_CLIENTS; i++) {
                if (strcmp(heartbeat_logs[i].ip_address, client_ip) == 0) {
                    log_index = i;
                    break;
                }
                if (heartbeat_logs[i].ip_address[0] == '\0' && log_index == -1) {
                    log_index = i;
                }
            }
            
            if (log_index >= 0) {
                if (heartbeat_logs[log_index].ip_address[0] == '\0' || 
                    (current_time - heartbeat_logs[log_index].last_log_time) >= heartbeat_log_interval) {
                    should_log = 1;
                    strcpy(heartbeat_logs[log_index].ip_address, client_ip);
                    heartbeat_logs[log_index].last_log_time = current_time;
                }
            }
            pthread_mutex_unlock(&heartbeat_log_mutex);
            
            // Only log if enough time has passed
            if (should_log) {
                printf("LOG: Heartbeat received from %s - Status: %s\n", 
                       client_ip, buffer);
            }
        }
    }
    
    return NULL;
}

// TCP client handler thread
void *handle_client(void *arg) {
    client_info_t *client = (client_info_t *)arg;
    char buffer[BUFFER_SIZE];
    char campus_name[50];
    char client_ip[20];
    int client_index = -1;
    
    strcpy(client_ip, inet_ntoa(client->client_addr.sin_addr));
    
    printf("Thread created for client %s:%d\n", 
           client_ip, ntohs(client->client_addr.sin_port));
    
    // Authentication
    memset(buffer, 0, BUFFER_SIZE);
    int bytes_received = recv(client->socket_fd, buffer, BUFFER_SIZE - 1, 0);
    
    if (bytes_received <= 0) {
        printf("Client disconnected during auth\n");
        close(client->socket_fd);
        free(client);
        pthread_exit(NULL);
    }
    
    buffer[bytes_received] = '\0';
    printf("Auth message received: %s\n", buffer);
    
    int client_udp_port;
    if (!parse_auth(buffer, campus_name, sizeof(campus_name), &client_udp_port)) {
        printf("Authentication failed for %s\n", client_ip);
        const char *error = "AUTH_FAILED";
        send(client->socket_fd, error, strlen(error), 0);
        close(client->socket_fd);
        free(client);
        pthread_exit(NULL);
    }
    
    printf("Authentication successful: Campus=%s, IP=%s, UDP Port=%d\n", campus_name, client_ip, client_udp_port);
    
    client_index = add_client(client->socket_fd, campus_name, client_ip, client_udp_port);
    if (client_index < 0) {
        printf("Failed to add client (max clients reached)\n");
        close(client->socket_fd);
        free(client);
        pthread_exit(NULL);
    }
    
    const char *ack = "AUTH_SUCCESS";
    send(client->socket_fd, ack, strlen(ack), 0);
    
    // Message routing loop
    while (1) {
        memset(buffer, 0, BUFFER_SIZE);
        bytes_received = recv(client->socket_fd, buffer, BUFFER_SIZE - 1, 0);
        
        if (bytes_received <= 0) {
            printf("Client %s disconnected\n", campus_name);
            break;
        }
        
        buffer[bytes_received] = '\0';
        printf("Received from %s: %s\n", campus_name, buffer);
        
        char target[50], dept[50], msg[BUFFER_SIZE];
        if (parse_message(buffer, target, dept, msg, 
                         sizeof(target), sizeof(dept), sizeof(msg))) {
            printf("Routing message: Target=%s, Dept=%s, Msg=%s\n", target, dept, msg);
            
            pthread_mutex_lock(&g_clients_mutex);
            int target_index = find_client_by_name(target);
            if (target_index >= 0 && g_clients[target_index].is_active) {
                int target_fd = g_clients[target_index].socket_fd;
                pthread_mutex_unlock(&g_clients_mutex);
                
                char forward_msg[BUFFER_SIZE];
                snprintf(forward_msg, sizeof(forward_msg), 
                        "From:%s,Dept:%s,Msg:%s", campus_name, dept, msg);
                
                if (send(target_fd, forward_msg, strlen(forward_msg), 0) < 0) {
                    printf("Failed to send message to %s\n", target);
                } else {
                    printf("Message routed to %s\n", target);
                }
            } else {
                pthread_mutex_unlock(&g_clients_mutex);
                printf("Target campus '%s' not found or inactive\n", target);
                const char *error = "TARGET_NOT_FOUND";
                send(client->socket_fd, error, strlen(error), 0);
            }
        }
    }
    
    remove_client(client->socket_fd);
    close(client->socket_fd);
    free(client);
    
    pthread_exit(NULL);
}

// TCP accept loop thread
void *tcp_accept_thread(void *arg) {
    int tcp_server_fd = *(int *)arg;
    struct sockaddr_in client_addr;
    socklen_t client_addr_len = sizeof(client_addr);
    pthread_t thread_id;
    
    printf("TCP accept thread started\n");
    
    while (1) {
        int client_fd = accept(tcp_server_fd, (struct sockaddr *)&client_addr, &client_addr_len);
        if (client_fd < 0) {
            perror("Accept failed");
            continue;
        }
        
        printf("New client connected from %s:%d\n", 
               inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));
        
        client_info_t *client = (client_info_t *)malloc(sizeof(client_info_t));
        if (client == NULL) {
            perror("Memory allocation failed");
            close(client_fd);
            continue;
        }
        
        client->socket_fd = client_fd;
        client->client_addr = client_addr;
        
        if (pthread_create(&thread_id, NULL, handle_client, (void *)client) != 0) {
            perror("Thread creation failed");
            close(client_fd);
            free(client);
            continue;
        }
        
        pthread_detach(thread_id);
    }
    
    return NULL;
}

// Admin UI - runs in main thread
void admin_ui() {
    char input[BUFFER_SIZE];
    char broadcast_msg[BUFFER_SIZE];
    
    while (1) {
        printf("\n=== Admin Menu ===\n");
        printf("1. View Status\n");
        printf("2. Broadcast Message\n");
        printf("3. Exit\n");
        printf("Enter choice: ");
        
        if (fgets(input, sizeof(input), stdin) == NULL) {
            break;
        }
        
        // Remove newline
        input[strcspn(input, "\n")] = 0;
        
        if (strcmp(input, "1") == 0) {
            // View Status
            pthread_mutex_lock(&g_clients_mutex);
            printf("\n=== Connected Clients ===\n");
            int count = 0;
            for (int i = 0; i < MAX_CLIENTS; i++) {
                if (g_clients[i].is_active) {
                    printf("%d. Campus: %s, IP: %s, UDP Port: %d, Socket: %d\n", 
                           ++count, g_clients[i].campus_name, 
                           g_clients[i].ip_address, g_clients[i].udp_port, g_clients[i].socket_fd);
                }
            }
            if (count == 0) {
                printf("No clients connected\n");
            }
            pthread_mutex_unlock(&g_clients_mutex);
        }
        else if (strcmp(input, "2") == 0) {
            // Broadcast Message
            printf("Enter broadcast message: ");
            if (fgets(broadcast_msg, sizeof(broadcast_msg), stdin) == NULL) {
                continue;
            }
            broadcast_msg[strcspn(broadcast_msg, "\n")] = 0;
            
            if (g_udp_broadcast_fd < 0) {
                printf("UDP broadcast socket not available\n");
                continue;
            }
            
            char broadcast_packet[BUFFER_SIZE];
            snprintf(broadcast_packet, sizeof(broadcast_packet), "BROADCAST:%s", broadcast_msg);
            
            pthread_mutex_lock(&g_clients_mutex);
            int sent_count = 0;
            for (int i = 0; i < MAX_CLIENTS; i++) {
                if (g_clients[i].is_active) {
                    struct sockaddr_in client_addr;
                    memset(&client_addr, 0, sizeof(client_addr));
                    client_addr.sin_family = AF_INET;
                    client_addr.sin_addr.s_addr = inet_addr(g_clients[i].ip_address);
                    client_addr.sin_port = htons(g_clients[i].udp_port); // Client's UDP listening port
                    
                    // Send broadcast using separate broadcast socket
                    if (sendto(g_udp_broadcast_fd, broadcast_packet, strlen(broadcast_packet), 0,
                              (struct sockaddr *)&client_addr, sizeof(client_addr)) >= 0) {
                        sent_count++;
                        printf("Broadcast sent to %s (%s)\n", 
                               g_clients[i].campus_name, g_clients[i].ip_address);
                    } else {
                        perror("Broadcast send failed");
                    }
                }
            }
            pthread_mutex_unlock(&g_clients_mutex);
            
            printf("Broadcast sent to %d client(s)\n", sent_count);
        }
        else if (strcmp(input, "3") == 0) {
            printf("Exiting admin UI...\n");
            exit(0);
        }
        else {
            printf("Invalid choice. Please try again.\n");
        }
    }
}

int main() {
    int tcp_server_fd, udp_server_fd;
    struct sockaddr_in server_addr;
    pthread_t tcp_thread_id, udp_thread_id;
    
    // Initialize campus database
    init_campus_database();
    
    // Initialize client list
    for (int i = 0; i < MAX_CLIENTS; i++) {
        g_clients[i].is_active = 0;
    }
    
    // Create TCP socket
    tcp_server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (tcp_server_fd < 0) {
        perror("TCP socket creation failed");
        exit(EXIT_FAILURE);
    }
    
    // Create UDP socket for receiving heartbeats
    udp_server_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_server_fd < 0) {
        perror("UDP socket creation failed");
        close(tcp_server_fd);
        exit(EXIT_FAILURE);
    }
    
    // Create separate UDP socket for sending broadcasts
    int udp_broadcast_fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_broadcast_fd < 0) {
        perror("UDP broadcast socket creation failed");
        close(tcp_server_fd);
        close(udp_server_fd);
        exit(EXIT_FAILURE);
    }
    
    g_udp_server_fd = udp_server_fd; // Store for receiving heartbeats
    g_udp_broadcast_fd = udp_broadcast_fd; // Store for sending broadcasts
    
    // Set socket options to allow address reuse
    int opt = 1;
    if (setsockopt(tcp_server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("TCP setsockopt failed");
    }
    if (setsockopt(udp_server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("UDP setsockopt failed");
    }
    if (setsockopt(udp_broadcast_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("UDP broadcast setsockopt failed");
    }
    
    // Configure TCP server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = inet_addr("127.0.0.1");
    server_addr.sin_port = htons(TCP_PORT);
    
    // Bind TCP socket
    if (bind(tcp_server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("TCP bind failed");
        close(tcp_server_fd);
        close(udp_server_fd);
        exit(EXIT_FAILURE);
    }
    
    // Configure UDP server address
    server_addr.sin_port = htons(UDP_PORT);
    
    // Bind UDP socket
    if (bind(udp_server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("UDP bind failed");
        close(tcp_server_fd);
        close(udp_server_fd);
        close(udp_broadcast_fd);
        exit(EXIT_FAILURE);
    }
    
    // Listen on TCP socket
    if (listen(tcp_server_fd, 5) < 0) {
        perror("Listen failed");
        close(tcp_server_fd);
        close(udp_server_fd);
        close(udp_broadcast_fd);
        exit(EXIT_FAILURE);
    }
    
    printf("=== Campus Network Server Started ===\n");
    printf("TCP listening on 127.0.0.1:%d\n", TCP_PORT);
    printf("UDP listening on 127.0.0.1:%d\n", UDP_PORT);
    
    // Start TCP accept thread
    if (pthread_create(&tcp_thread_id, NULL, tcp_accept_thread, &tcp_server_fd) != 0) {
        perror("TCP thread creation failed");
        close(tcp_server_fd);
        close(udp_server_fd);
        close(udp_broadcast_fd);
        exit(EXIT_FAILURE);
    }
    pthread_detach(tcp_thread_id);
    
    // Start UDP listener thread
    if (pthread_create(&udp_thread_id, NULL, udp_listener_thread, &udp_server_fd) != 0) {
        perror("UDP thread creation failed");
        close(tcp_server_fd);
        close(udp_server_fd);
        close(udp_broadcast_fd);
        exit(EXIT_FAILURE);
    }
    pthread_detach(udp_thread_id);
    
    // Main thread becomes admin UI
    sleep(1); // Give threads time to start
    admin_ui();
    
    close(tcp_server_fd);
    close(udp_server_fd);
    close(udp_broadcast_fd);
    return 0;
}

