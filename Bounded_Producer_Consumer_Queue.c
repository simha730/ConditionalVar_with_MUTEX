#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>

#define QUEUE_SIZE 10
#define PRODUCER_COUNT  10 
#define NO_OF_PRODUCERS  5 
#define NO_OF_CONSUMERS  5

int queue[QUEUE_SIZE];
int rear = 0;
int front = 0;
int count = 0;
int producers_done = 0; 

// condition variables + mutex
pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t not_full = PTHREAD_COND_INITIALIZER;
pthread_cond_t not_empty = PTHREAD_COND_INITIALIZER;

void enqueue(int data) {
    pthread_mutex_lock(&mutex);
    while (count == QUEUE_SIZE) {
        pthread_cond_wait(&not_full, &mutex);
    }
    queue[rear] = data;
    rear = (rear + 1) % QUEUE_SIZE;
    count++;

    pthread_cond_signal(&not_empty);
    pthread_mutex_unlock(&mutex);
}

int dequeue(int *success) {
    int data;
    pthread_mutex_lock(&mutex);
    while (count == 0 && producers_done < NO_OF_PRODUCERS) {
        pthread_cond_wait(&not_empty, &mutex);
    }

    if (count == 0 && producers_done == NO_OF_PRODUCERS) {
      
        *success = 0;
        pthread_mutex_unlock(&mutex);
        return -1;
    }

    data = queue[front];
    front = (front + 1) % QUEUE_SIZE;
    count--;

    pthread_cond_signal(&not_full);
    pthread_mutex_unlock(&mutex);

    *success = 1;
    return data;
}

void *producer(void *arg) {
    int id = *(int *)arg;
    for (int i = 0; i < PRODUCER_COUNT; ++i) {
        int data = id * 100 + i;
        enqueue(data);
        printf("Producer %d produced %d\n", id, data);
        usleep(rand() % 200000);
    }

    pthread_mutex_lock(&mutex);
    producers_done++;
    pthread_cond_broadcast(&not_empty); 
    pthread_mutex_unlock(&mutex);

    return NULL;
}

void *consumer(void *arg) {
    int id = *(int *)arg;
    while (1) {
        int success;
        int data = dequeue(&success);
        if (!success) break;  

        printf("Consumer %d consumed %d\n", id, data);
        usleep(rand() % 300000);
    }
    return NULL;
}

int main() {
    pthread_t producers[NO_OF_PRODUCERS];
    pthread_t consumers[NO_OF_CONSUMERS];
    int ids_producers[NO_OF_PRODUCERS];
    int ids_consumers[NO_OF_CONSUMERS];

    for (int i = 0; i < NO_OF_PRODUCERS; i++) {
        ids_producers[i] = i + 1;
        if (pthread_create(&producers[i], NULL, producer, &ids_producers[i]) != 0) {
            perror("pthread_create producer");
            exit(EXIT_FAILURE);
        }
    }

    for (int i = 0; i < NO_OF_CONSUMERS; i++) {
        ids_consumers[i] = i + 1;
        if (pthread_create(&consumers[i], NULL, consumer, &ids_consumers[i]) != 0) {
            perror("pthread_create consumer");
            exit(EXIT_FAILURE);
        }
    }

    for (int i = 0; i < NO_OF_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }

    for (int i = 0; i < NO_OF_CONSUMERS; i++) {
        pthread_join(consumers[i], NULL);
    }

    return 0;
}
