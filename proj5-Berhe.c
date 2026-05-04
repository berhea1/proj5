#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <signal.h>
#include <pthread.h>
#include <semaphore.h>
#include <time.h>
#include <stdbool.h>
#include <errno.h>

#define TEAM_SIZE 3 // Const Variable for Max Team Size

typedef struct{
    pthread_barrier_t barrier; // Block threads once full team forms (1 Lead, 2 Seconds)
    pthread_mutex_t team_lock; // Lock for when a formed team clips in

    sem_t leadSlots; // For Team Formation
    sem_t secondSlots; // For Team Formation
    sem_t teamReady; // For Barrier Access 

    int currTeamCnt; // Count that tracks current # of threads in team
} Rescuer;

typedef struct{
    int id;
    const char *type;
    Rescuer *sync;
} ThreadData;

static Rescuer rescue; // Global Instance for Synchronization variables


void clipin (const char * type, int id){ // Given output function
    printf ("%s [%d] clipped in!\n", type, id);
}


void reset_team(Rescuer *sync){
    pthread_mutex_lock(&sync->team_lock); //Acquire lock briefly to reset slots for next team

    sync->currTeamCnt--;

    if(sync->currTeamCnt == 0){
        sem_post(&sync->leadSlots); // Unblocks one lead
        sem_post(&sync->secondSlots);
        sem_post(&sync->secondSlots);
    }

    pthread_mutex_unlock(&sync->team_lock); //Release lock when done updating
}

void cleanup_thread_data(void *arg){
    free(arg); // Free memory of passed Thread Data pointer
}

void *rescuer_thread(void *arg){ // Thread Function for Leads & Seconds (Critical Section)
    ThreadData *data = (ThreadData *)arg;
    Rescuer *sync = data->sync; // Local Pointer for less typing

    pthread_cleanup_push(cleanup_thread_data, data); // Push Thread Data and clean_up function to Internal Stack
    if (data->type[0] == 'l') { // Check Rescuer type (Lead or Second)
        sem_wait(&sync->leadSlots); // Block & Wait for open Lead Slot
    } else {
        sem_wait(&sync->secondSlots); // Block & Wait for open Second Slot
    }

    pthread_mutex_lock(&sync->team_lock);
    sync->currTeamCnt++; // Acquires lock to update

    if (sync->currTeamCnt == TEAM_SIZE){ // ONLY complete teams may clip in/enter barrier
        sem_post(&sync->teamReady);   
        sem_post(&sync->teamReady);
        sem_post(&sync->teamReady);
    }
    pthread_mutex_unlock(&sync->team_lock);

    sem_wait(&sync->teamReady); // Incomplete teams wait here until complete
    clipin(data->type, data->id);
    pthread_barrier_wait(&sync->barrier); // Blocks threads a proper team arrives
  
    printf("%s [%d] embarking!\n", data->type, data->id);
    reset_team(sync);
    pthread_cleanup_pop(1); // Call clean_up function to free thread allocation, then pops
    return NULL;
}


int main(int argc, char* argv[]){
// Collect Input from User
    if(argc != 2){
        printf ("Usage: %s <number of threads>\n", argv[0]);
        return 1;
    }
    int n = atoi(argv[1]); // Read thread count as int

    if(n <= 0){
        printf("Thread count must be positive.\n");
        return 1;
    }

    int createdCount = 0; // Count of threads that were successfully created
    pthread_t *threads = malloc(sizeof(pthread_t) * n);

    if (threads == NULL){
        perror("malloc");
        return 1;
    }

    srand(time(NULL)); // Initialize time

// Initialize Barrier and Lock
    pthread_barrier_init(&rescue.barrier, NULL, TEAM_SIZE);
    pthread_mutex_init(&rescue.team_lock, NULL);

    sem_init(&rescue.leadSlots, 0, 1);
    sem_init(&rescue.secondSlots, 0, 2);
    sem_init(&rescue.teamReady, 0, 0);
    rescue.currTeamCnt = 0;

// Lead and Second Rescuer Count
    int leadCount = 0;
    int secondCount = 0;

    printf ("Rescue simulation has begun.\n");

// Attempt to create rescue threads based on user-passed argument
// Output when formed team is embarking
    for(int i = 0; i < n; i++){ 
        ThreadData *data = malloc(sizeof(ThreadData)); // Allocate ThreadData memory

        if (data == NULL){ // Null case error handling
            perror("malloc");
            break;
        }

        data->sync = &rescue; // Synchronization with thread Barrier, Lock, and Semaphores

        int r = rand() % 3; // Generate random number (0-2)

        if (r == 0){
            leadCount++;
            data->id = leadCount;
            data->type = "lead";

            if (pthread_create(&threads[createdCount], NULL, rescuer_thread, data) != 0){
                perror("pthread_create");
                free(data);
            } else {
                createdCount++;
            }
        } else {
            secondCount++;
            data->id = secondCount;
            data->type = "second";

            if (pthread_create(&threads[createdCount], NULL, rescuer_thread, data) != 0){
                perror("pthread_create");
                free(data);
            } else {
                createdCount++;
            }
        }

        sleep(1);
    }
    
    sleep(3);

    // Hanging Thread Handling (Stuck Waiting)
    for (int i = 0; i < createdCount; i++) {
        pthread_cancel(threads[i]); // Cancel Remaining Threads (auto invokes cleanup)
    }

    for (int i = 0; i < createdCount; i++){
        pthread_join(threads[i], NULL); // Join Remaining Threads
    }

    // Output Results
    printf("Rescue simulation ended:\n");
    printf("lead threads: %d\n", leadCount);
    printf("second threads: %d\n", secondCount);

    free(threads); // Deallocate array

    // Destroy Barrier, Lock, and Semaphores
    pthread_barrier_destroy(&rescue.barrier);
    pthread_mutex_destroy(&rescue.team_lock);

    sem_destroy(&rescue.leadSlots);
    sem_destroy(&rescue.secondSlots);

    return 0;
}