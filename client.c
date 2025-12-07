/*
 * Final Client Implementation
 * Complete client with TCP message sending/receiving and UDP heartbeat/broadcast receiving
 * Includes user interface for sending messages
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>

#define SERVER_IP "127.0.0.1"
#define TCP_PORT 8888
#define UDP_PORT 8889
#define BUFFER_SIZE 1024

int tcp_socket = -1;
int udp_socket = -1;
int udp_listen_socket = -1;
int client_running = 1;
char campus_name[50] = "Lahore";

// Heartbeat thread - sends status every 10 seconds
void *heartbeat_thread(void *arg) {
    struct sockaddr_in server_addr;
    char status_msg[BUFFER_SIZE];
    
    // Configure UDP server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = inet_addr(SERVER_IP);
    server_addr.sin_port = htons(UDP_PORT);
    
    printf("Heartbeat thread started\n");
    
    while (client_running) {
        // Send heartbeat/status packet
        snprintf(status_msg, sizeof(status_msg), "Status:Online,Campus:%s", campus_name);
        
        if (sendto(udp_socket, status_msg, strlen(status_msg), 0,
                  (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
            perror("Heartbeat send failed");
        }
        
        // Sleep for 10 seconds
        sleep(10);
    }
    
    return NULL;
}

// TCP receiver thread - receives messages from other campuses
void *tcp_receiver_thread(void *arg) {
    char buffer[BUFFER_SIZE];
    
    printf("TCP receiver thread started\n");
    
    while (client_running && tcp_socket >= 0) {
        memset(buffer, 0, BUFFER_SIZE);
        int bytes_received = recv(tcp_socket, buffer, BUFFER_SIZE - 1, 0);
        
        if (bytes_received > 0) {
            buffer[bytes_received] = '\0';
            printf("\n>>> MESSAGE RECEIVED: %s\n", buffer);
            printf("Enter choice: ");  // Prompt for next input
            fflush(stdout);
        } else if (bytes_received == 0) {
            printf("\nServer disconnected\n");
            client_running = 0;
            break;
        } else {
            // Error or would block
            usleep(100000); // Sleep 100ms
        }
    }
    
    return NULL;
}

// UDP receiver thread - receives broadcast messages
void *udp_receiver_thread(void *arg) {
    int udp_listen = *(int *)arg;
    char buffer[BUFFER_SIZE];
    struct sockaddr_in sender_addr;
    socklen_t sender_addr_len = sizeof(sender_addr);
    
    printf("UDP receiver thread started\n");
    
    while (client_running && udp_listen >= 0) {
        memset(buffer, 0, BUFFER_SIZE);
        int bytes_received = recvfrom(udp_listen, buffer, BUFFER_SIZE - 1, 0,
                                     (struct sockaddr *)&sender_addr, &sender_addr_len);
        
        if (bytes_received > 0) {
            buffer[bytes_received] = '\0';
            if (strncmp(buffer, "BROADCAST:", 10) == 0) {
                printf("\n>>> BROADCAST RECEIVED: %s\n", buffer + 10);
                printf("Enter choice: ");  // Prompt for next input
                fflush(stdout);
            }
        } else {
            usleep(100000); // Sleep 100ms
        }
    }
    
    return NULL;
}

int main(int argc, char *argv[]) {
    struct sockaddr_in server_addr, client_udp_addr;
    char buffer[BUFFER_SIZE];
    char password[50] = "NU-LHR-123";
    pthread_t heartbeat_tid, tcp_receiver_tid, udp_receiver_tid;
    
    // Allow campus name to be passed as argument
    if (argc >= 2) {
        strncpy(campus_name, argv[1], sizeof(campus_name) - 1);
    }
    if (argc >= 3) {
        strncpy(password, argv[2], sizeof(password) - 1);
    }
    
    // Create TCP socket
    tcp_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (tcp_socket < 0) {
        perror("TCP socket creation failed");
        exit(EXIT_FAILURE);
    }
    
    // Create UDP socket for sending
    udp_socket = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_socket < 0) {
        perror("UDP socket creation failed");
        close(tcp_socket);
        exit(EXIT_FAILURE);
    }
    
    // Create UDP socket for receiving broadcasts
    udp_listen_socket = socket(AF_INET, SOCK_DGRAM, 0);
    if (udp_listen_socket < 0) {
        perror("UDP listen socket creation failed");
        close(tcp_socket);
        close(udp_socket);
        exit(EXIT_FAILURE);
    }
    
    // Bind UDP listen socket to port 0 (let OS assign available port)
    memset(&client_udp_addr, 0, sizeof(client_udp_addr));
    client_udp_addr.sin_family = AF_INET;
    client_udp_addr.sin_addr.s_addr = INADDR_ANY;
    client_udp_addr.sin_port = 0; // Let OS assign available port
    
    if (bind(udp_listen_socket, (struct sockaddr *)&client_udp_addr, 
             sizeof(client_udp_addr)) < 0) {
        perror("UDP listen bind failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    
    // Get the assigned port
    socklen_t addr_len = sizeof(client_udp_addr);
    if (getsockname(udp_listen_socket, (struct sockaddr *)&client_udp_addr, &addr_len) < 0) {
        perror("getsockname failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    int assigned_udp_port = ntohs(client_udp_addr.sin_port);
    printf("UDP listening port assigned: %d\n", assigned_udp_port);
    
    // Configure TCP server address
    memset(&server_addr, 0, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = inet_addr(SERVER_IP);
    server_addr.sin_port = htons(TCP_PORT);
    
    // Connect to TCP server
    if (connect(tcp_socket, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("TCP connection failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    
    printf("Connected to server at %s:%d (TCP)\n", SERVER_IP, TCP_PORT);
    
    // Send authentication with UDP port
    char auth_msg[BUFFER_SIZE];
    snprintf(auth_msg, sizeof(auth_msg), "Campus:%s,Pass:%s,UDPPort:%d", 
             campus_name, password, assigned_udp_port);
    
    if (send(tcp_socket, auth_msg, strlen(auth_msg), 0) < 0) {
        perror("Auth send failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    
    printf("Sent authentication: %s\n", auth_msg);
    
    // Receive auth response
    memset(buffer, 0, BUFFER_SIZE);
    int bytes_received = recv(tcp_socket, buffer, BUFFER_SIZE - 1, 0);
    if (bytes_received <= 0) {
        printf("Server disconnected\n");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    
    buffer[bytes_received] = '\0';
    printf("Auth response: %s\n", buffer);
    
    if (strcmp(buffer, "AUTH_SUCCESS") != 0) {
        printf("Authentication failed!\n");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    
    printf("Authentication successful!\n");
    
    // Start threads
    if (pthread_create(&heartbeat_tid, NULL, heartbeat_thread, NULL) != 0) {
        perror("Heartbeat thread creation failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    pthread_detach(heartbeat_tid);
    
    if (pthread_create(&tcp_receiver_tid, NULL, tcp_receiver_thread, NULL) != 0) {
        perror("TCP receiver thread creation failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    pthread_detach(tcp_receiver_tid);
    
    if (pthread_create(&udp_receiver_tid, NULL, udp_receiver_thread, &udp_listen_socket) != 0) {
        perror("UDP receiver thread creation failed");
        close(tcp_socket);
        close(udp_socket);
        close(udp_listen_socket);
        exit(EXIT_FAILURE);
    }
    pthread_detach(udp_receiver_tid);
    
    // Main UI loop
    char input[BUFFER_SIZE];
    char target[50], dept[50], message[200];
    
    printf("\n=== Campus Network Client ===\n");
    printf("Campus: %s\n", campus_name);
    
    while (client_running) {
        printf("\n=== Menu ===\n");
        printf("1. Send Message\n");
        printf("2. Exit\n");
        printf("Enter choice: ");
        
        if (fgets(input, sizeof(input), stdin) == NULL) {
            break;
        }
        
        // Remove newline
        input[strcspn(input, "\n")] = 0;
        
        if (strcmp(input, "1") == 0) {
            // Send Message
            printf("Enter target campus: ");
            if (fgets(target, sizeof(target), stdin) == NULL) continue;
            target[strcspn(target, "\n")] = 0;
            
            printf("Enter department: ");
            if (fgets(dept, sizeof(dept), stdin) == NULL) continue;
            dept[strcspn(dept, "\n")] = 0;
            
            printf("Enter message: ");
            if (fgets(message, sizeof(message), stdin) == NULL) continue;
            message[strcspn(message, "\n")] = 0;
            
            char send_msg[BUFFER_SIZE];
            snprintf(send_msg, sizeof(send_msg), "$send<%s><%s><%s>", target, dept, message);
            
            printf("Sending: %s\n", send_msg);
            if (send(tcp_socket, send_msg, strlen(send_msg), 0) < 0) {
                perror("Message send failed");
            } else {
                printf("Message sent successfully\n");
            }
        }
        else if (strcmp(input, "2") == 0) {
            printf("Exiting...\n");
            client_running = 0;
            break;
        }
        else {
            printf("Invalid choice. Please try again.\n");
        }
    }
    
    // Cleanup
    close(tcp_socket);
    close(udp_socket);
    close(udp_listen_socket);
    
    return 0;
}

