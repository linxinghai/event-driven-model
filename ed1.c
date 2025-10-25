#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <string.h>
#include <time.h>

// ==================== 抽象层接口定义 ====================

// 事件类型抽象
typedef enum {
    EVENT_NONE = 0,
    EVENT_TIMER,
    EVENT_KEY_INPUT,
    EVENT_NETWORK,
    EVENT_SENSOR,
    EVENT_USER_DEFINED,
    EVENT_MAX_TYPES
} EventType;

// 事件抽象接口
typedef struct {
    EventType type;
    int id;
    void* data;
    size_t data_len;
    unsigned long timestamp;
    int priority;  // 事件优先级
} IEvent;

// 事件处理器抽象接口
typedef void (*IEventHandler)(IEvent event);

// 任务抽象接口
typedef struct {
    char name[32];
    IEventHandler handler;
    EventType subscribed_events[EVENT_MAX_TYPES];
    int event_count;
    pthread_t thread_id;
    int enabled;
} ITask;

// 调度器抽象接口
typedef struct {
    int (*init)(void);
    int (*start)(void);
    int (*stop)(void);
    int (*publish_event)(IEvent event);
    int (*subscribe_task)(ITask* task, EventType event_type);
    int (*unsubscribe_task)(ITask* task, EventType event_type);
    void (*get_stats)(void);
} IScheduler;

// 事件队列抽象接口
typedef struct {
    int (*push)(IEvent event);
    int (*pop)(IEvent* event);
    int (*get_size)(void);
    int (*get_capacity)(void);
    void (*cleanup)(void);
} IEventQueue;

// ==================== 具体实现层 ====================

// 事件队列节点
typedef struct EventNode {
    IEvent event;
    struct EventNode* next;
} EventNode;

// 事件队列具体实现
typedef struct {
    EventNode* front;
    EventNode* rear;
    pthread_mutex_t mutex;
    pthread_cond_t cond;
    int count;
    int max_size;
} ConcreteEventQueue;

static ConcreteEventQueue g_concrete_queue;

// 任务注册表项
typedef struct {
    EventType type;
    IEventHandler handler;
    char task_name[32];
} TaskRegistryEntry;

// 调度器具体实现
typedef struct {
    TaskRegistryEntry registry[EVENT_MAX_TYPES];
    int registry_count;
    pthread_t scheduler_thread;
    int running;
    int processed_events;
    int dropped_events;
} ConcreteScheduler;

static ConcreteScheduler g_concrete_scheduler;

// ==================== 事件队列具体实现 ====================

int event_queue_push_impl(IEvent event) {
    pthread_mutex_lock(&g_concrete_queue.mutex);
    
    if (g_concrete_queue.count >= g_concrete_queue.max_size) {
        pthread_mutex_unlock(&g_concrete_queue.mutex);
        g_concrete_scheduler.dropped_events++;
        return -1;
    }
    
    EventNode* new_node = (EventNode*)malloc(sizeof(EventNode));
    if (!new_node) {
        pthread_mutex_unlock(&g_concrete_queue.mutex);
        return -1;
    }
    
    // 复制事件数据
    new_node->event = event;
    if (event.data != NULL && event.data_len > 0) {
        new_node->event.data = malloc(event.data_len);
        if (new_node->event.data) {
            memcpy(new_node->event.data, event.data, event.data_len);
        }
    }
    
    new_node->next = NULL;
    
    if (g_concrete_queue.rear == NULL) {
        g_concrete_queue.front = g_concrete_queue.rear = new_node;
    } else {
        g_concrete_queue.rear->next = new_node;
        g_concrete_queue.rear = new_node;
    }
    
    g_concrete_queue.count++;
    pthread_cond_signal(&g_concrete_queue.cond);
    pthread_mutex_unlock(&g_concrete_queue.mutex);
    
    return 0;
}

int event_queue_pop_impl(IEvent* event) {
    pthread_mutex_lock(&g_concrete_queue.mutex);
    
    while (g_concrete_queue.front == NULL) {
        pthread_cond_wait(&g_concrete_queue.cond, &g_concrete_queue.mutex);
    }
    
    EventNode* temp = g_concrete_queue.front;
    *event = temp->event;
    
    g_concrete_queue.front = g_concrete_queue.front->next;
    if (g_concrete_queue.front == NULL) {
        g_concrete_queue.rear = NULL;
    }
    
    g_concrete_queue.count--;
    free(temp);
    pthread_mutex_unlock(&g_concrete_queue.mutex);
    
    return 0;
}

int event_queue_get_size_impl(void) {
    pthread_mutex_lock(&g_concrete_queue.mutex);
    int size = g_concrete_queue.count;
    pthread_mutex_unlock(&g_concrete_queue.mutex);
    return size;
}

int event_queue_get_capacity_impl(void) {
    return g_concrete_queue.max_size;
}

void event_queue_cleanup_impl(void) {
    pthread_mutex_lock(&g_concrete_queue.mutex);
    
    EventNode* current = g_concrete_queue.front;
    while (current != NULL) {
        EventNode* next = current->next;
        if (current->event.data != NULL) {
            free(current->event.data);
        }
        free(current);
        current = next;
    }
    
    g_concrete_queue.front = g_concrete_queue.rear = NULL;
    g_concrete_queue.count = 0;
    pthread_mutex_unlock(&g_concrete_queue.mutex);
}

// ==================== 调度器具体实现 ====================

int scheduler_init_impl(void) {
    memset(&g_concrete_scheduler, 0, sizeof(ConcreteScheduler));
    g_concrete_scheduler.running = 0;
    g_concrete_scheduler.processed_events = 0;
    g_concrete_scheduler.dropped_events = 0;
    
    // 初始化事件队列
    memset(&g_concrete_queue, 0, sizeof(ConcreteEventQueue));
    g_concrete_queue.max_size = 100;
    pthread_mutex_init(&g_concrete_queue.mutex, NULL);
    pthread_cond_init(&g_concrete_queue.cond, NULL);
    
    printf("[Scheduler] Initialized with queue capacity: %d\n", g_concrete_queue.max_size);
    return 0;
}

int scheduler_publish_event_impl(IEvent event) {
    if (event.timestamp == 0) {
        event.timestamp = (unsigned long)time(NULL);
    }
    
    int result = event_queue_push_impl(event);
    if (result == 0) {
        printf("[Scheduler] Event published: type=%d, id=%d, priority=%d\n", 
               event.type, event.id, event.priority);
    } else {
        printf("[Scheduler] Failed to publish event: type=%d, id=%d\n", 
               event.type, event.id);
    }
    
    return result;
}

int scheduler_subscribe_task_impl(ITask* task, EventType event_type) {
    if (g_concrete_scheduler.registry_count >= EVENT_MAX_TYPES) {
        printf("[Scheduler] Registry full, cannot subscribe\n");
        return -1;
    }
    
    // 检查是否已注册
    for (int i = 0; i < g_concrete_scheduler.registry_count; i++) {
        if (g_concrete_scheduler.registry[i].type == event_type) {
            printf("[Scheduler] Event type %d already registered\n", event_type);
            return -1;
        }
    }
    
    // 注册新的事件处理器
    g_concrete_scheduler.registry[g_concrete_scheduler.registry_count].type = event_type;
    g_concrete_scheduler.registry[g_concrete_scheduler.registry_count].handler = task->handler;
    strncpy(g_concrete_scheduler.registry[g_concrete_scheduler.registry_count].task_name, 
            task->name, 31);
    g_concrete_scheduler.registry_count++;
    
    printf("[Scheduler] Task '%s' subscribed to event type %d\n", task->name, event_type);
    return 0;
}

int scheduler_unsubscribe_task_impl(ITask* task, EventType event_type) {
    for (int i = 0; i < g_concrete_scheduler.registry_count; i++) {
        if (g_concrete_scheduler.registry[i].type == event_type && 
            strcmp(g_concrete_scheduler.registry[i].task_name, task->name) == 0) {
            // 移除注册项
            for (int j = i; j < g_concrete_scheduler.registry_count - 1; j++) {
                g_concrete_scheduler.registry[j] = g_concrete_scheduler.registry[j + 1];
            }
            g_concrete_scheduler.registry_count--;
            printf("[Scheduler] Task '%s' unsubscribed from event type %d\n", task->name, event_type);
            return 0;
        }
    }
    return -1;
}

void* scheduler_thread_func(void* arg) {
    printf("[Scheduler] Scheduler thread started\n");
    
    while (g_concrete_scheduler.running) {
        IEvent event;
        if (event_queue_pop_impl(&event) == 0) {
            printf("[Scheduler] Processing event: type=%d, id=%d\n", event.type, event.id);
            
            // 查找对应的任务处理器
            IEventHandler handler = NULL;
            for (int i = 0; i < g_concrete_scheduler.registry_count; i++) {
                if (g_concrete_scheduler.registry[i].type == event.type) {
                    handler = g_concrete_scheduler.registry[i].handler;
                    break;
                }
            }
            
            if (handler != NULL) {
                handler(event);
                g_concrete_scheduler.processed_events++;
            } else {
                printf("[Scheduler] No handler for event type %d\n", event.type);
            }
            
            // 清理事件数据
            if (event.data != NULL) {
                free(event.data);
            }
        }
        
        usleep(100000); // 100ms 调度间隔
    }
    
    printf("[Scheduler] Scheduler thread stopped\n");
    return NULL;
}

int scheduler_start_impl(void) {
    if (g_concrete_scheduler.running) {
        printf("[Scheduler] Scheduler already running\n");
        return -1;
    }
    
    g_concrete_scheduler.running = 1;
    pthread_create(&g_concrete_scheduler.scheduler_thread, NULL, scheduler_thread_func, NULL);
    
    printf("[Scheduler] Scheduler started\n");
    return 0;
}

int scheduler_stop_impl(void) {
    if (!g_concrete_scheduler.running) {
        return -1;
    }
    
    g_concrete_scheduler.running = 0;
    pthread_join(g_concrete_scheduler.scheduler_thread, NULL);
    
    printf("[Scheduler] Scheduler stopped\n");
    return 0;
}

void scheduler_get_stats_impl(void) {
    printf("\n=== Scheduler Statistics ===\n");
    printf("Processed events: %d\n", g_concrete_scheduler.processed_events);
    printf("Dropped events: %d\n", g_concrete_scheduler.dropped_events);
    printf("Queue size: %d/%d\n", event_queue_get_size_impl(), event_queue_get_capacity_impl());
    printf("Registered handlers: %d\n", g_concrete_scheduler.registry_count);
    printf("============================\n");
}

// ==================== 抽象接口实例化 ====================

// 事件队列抽象接口实例
static IEventQueue EventQueue = {
    .push = event_queue_push_impl,
    .pop = event_queue_pop_impl,
    .get_size = event_queue_get_size_impl,
    .get_capacity = event_queue_get_capacity_impl,
    .cleanup = event_queue_cleanup_impl
};

// 调度器抽象接口实例
static IScheduler Scheduler = {
    .init = scheduler_init_impl,
    .start = scheduler_start_impl,
    .stop = scheduler_stop_impl,
    .publish_event = scheduler_publish_event_impl,
    .subscribe_task = scheduler_subscribe_task_impl,
    .unsubscribe_task = scheduler_unsubscribe_task_impl,
    .get_stats = scheduler_get_stats_impl
};

// ==================== 具体任务实现 ====================

// 定时器事件处理函数
void timer_event_handler(IEvent event) {
    printf("[TimerTask] Handling timer event %d (priority: %d)\n", event.id, event.priority);
    printf("[TimerTask] Performing periodic task at %lu...\n", event.timestamp);
}

// 键盘输入事件处理函数  
void key_input_handler(IEvent event) {
    printf("[KeyInputTask] Handling key input event %d\n", event.id);
    
    if (event.data != NULL) {
        printf("[KeyInputTask] Key pressed: %s\n", (char*)event.data);
    }
    
    printf("[KeyInputTask] Processing user input...\n");
}

// 网络事件处理函数
void network_event_handler(IEvent event) {
    printf("[NetworkTask] Handling network event %d\n", event.id);
    
    if (event.data != NULL) {
        printf("[NetworkTask] Received data: %s\n", (char*)event.data);
    }
    
    printf("[NetworkTask] Processing network packet...\n");
}

// 传感器事件处理函数
void sensor_event_handler(IEvent event) {
    printf("[SensorTask] Handling sensor event %d\n", event.id);
    
    if (event.data != NULL) {
        int sensor_value = *(int*)event.data;
        printf("[SensorTask] Sensor value: %d\n", sensor_value);
        
        if (sensor_value > 50) {
            printf("[SensorTask] High value detected! Taking action...\n");
        }
    }
}

// 事件生产者任务
void* event_producer_task(void* arg) {
    printf("[EventProducer] Event producer started\n");
    int event_id = 0;
    
    while (1) {
        // 产生不同类型的事件
        IEvent event;
        event.id = event_id++;
        event.timestamp = (unsigned long)time(NULL);
        event.data = NULL;
        event.data_len = 0;
        
        // 轮询不同类型的事件
        switch (event_id % 4) {
            case 0:
                event.type = EVENT_TIMER;
                event.priority = 1;
                break;
            case 1:
                event.type = EVENT_KEY_INPUT;
                event.priority = 2;
                {
                    char* key_data = "Enter Key";
                    event.data_len = strlen(key_data) + 1;
                    event.data = key_data;
                }
                break;
            case 2:
                event.type = EVENT_NETWORK;
                event.priority = 3;
                {
                    char* net_data = "Network Packet";
                    event.data_len = strlen(net_data) + 1;
                    event.data = net_data;
                }
                break;
            case 3:
                event.type = EVENT_SENSOR;
                event.priority = 1;
                {
                    int sensor_value = rand() % 100;
                    event.data_len = sizeof(int);
                    event.data = &sensor_value;
                }
                break;
        }
        
        Scheduler.publish_event(event);
        sleep(2); // 每2秒产生一个事件
    }
    
    return NULL;
}

// ==================== 应用层代码 ====================

int main(void) {
    printf("Starting Abstract Event-Driven System...\n");
    
    // 初始化调度器
    Scheduler.init();
    
    // 创建并注册任务
    ITask timer_task = {
        .name = "TimerTask",
        .handler = timer_event_handler,
        .enabled = 1
    };
    
    ITask key_input_task = {
        .name = "KeyInputTask", 
        .handler = key_input_handler,
        .enabled = 1
    };
    
    ITask network_task = {
        .name = "NetworkTask",
        .handler = network_event_handler,
        .enabled = 1
    };
    
    ITask sensor_task = {
        .name = "SensorTask",
        .handler = sensor_event_handler,
        .enabled = 1
    };
    
    // 订阅事件
    Scheduler.subscribe_task(&timer_task, EVENT_TIMER);
    Scheduler.subscribe_task(&key_input_task, EVENT_KEY_INPUT);
    Scheduler.subscribe_task(&network_task, EVENT_NETWORK);
    Scheduler.subscribe_task(&sensor_task, EVENT_SENSOR);
    
    // 启动调度器
    Scheduler.start();
    
    // 启动事件生产者
    pthread_t producer_thread;
    pthread_create(&producer_thread, NULL, event_producer_task, NULL);
    
    printf("Abstract event-driven system started successfully\n");
    printf("Using abstract interfaces:\n");
    printf("  - IEventQueue with %d capacity\n", EventQueue.get_capacity());
    printf("  - IScheduler with event publishing/subscription\n");
    
    // 运行一段时间后显示统计信息
    sleep(10);
    Scheduler.get_stats();
    
    // 再运行一段时间
    sleep(5);
    Scheduler.get_stats();
    
    // 清理资源
    printf("Shutting down system...\n");
    Scheduler.stop();
    EventQueue.cleanup();
    
    printf("System shutdown complete\n");
    return 0;
}