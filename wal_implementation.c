#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <stdbool.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <stdint.h>

static const char *WAL_PATH = "wal.log";
static const char *DB_PATH = "db.txt";
static const char *DB_TMP_PATH = "db.txt.tmp";

// safe write helper function
static ssize_t safe_write_all(int fd, const void *buf, size_t count) {
    const char *p = buf;
    size_t left = count;
    while (left > 0) {
        ssize_t w = write(fd, p, left);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        left -= (size_t)w;
        p += w;
    }
    return (ssize_t)count;
}

// Method to app a single line to a file with optional fsync file descriptor
static int append_line_to_file(const char *path, const char *line, bool do_fsync) {
    int fd = open(path, O_WRONLY | O_APPEND | O_CREAT, 0644);
    if (fd < 0) {
        perror("open append");
        return -1;
    }
    size_t len = strlen(line);
    if (safe_write_all(fd, line, len) != (ssize_t)len) {
        perror("write append");
        close(fd);
        return -1;
    }
    if (safe_write_all(fd, "\n", 1) != 1) {
        perror("write newline");
        close(fd);
        return -1;
    }
    if (do_fsync) {
        if (fsync(fd) != 0) {
            perror("fsync wal");
            close(fd);
            return -1;
        }
    }
    if (close(fd) != 0) {
        perror("close append");
        return -1;
    }
    return 0;
}

// key-value pair struct
typedef struct {
    char *key;
    char *value;
} kv_pair;

typedef struct {
    kv_pair *items;
    size_t count;
    size_t capacity;
} kv_map;

static void kv_map_init(kv_map *m) {
    m->items = NULL;
    m->count = 0;
    m->capacity = 0;
}

static void kv_map_free(kv_map *m) {
    for (size_t i = 0; i < m->count; ++i) {
        free(m->items[i].key);
        free(m->items[i].value);
    }
    free(m->items);
    m->items = NULL;
    m->count = 0;
    m->capacity = 0;
}

static int kv_map_find_index(kv_map *m, const char *key) {
    for (size_t i = 0; i < m->count; ++i) {
        if (strcmp(m->items[i].key, key) == 0) return (int)i;
    }
    return -1;
}

static int kv_map_set(kv_map *m, const char *key, const char *value) {
    int idx = kv_map_find_index(m, key);
    if (idx >= 0) {
        free(m->items[idx].value);
        m->items[idx].value = strdup(value);
        if (!m->items[idx].value) return -1;
        return 0;
    }
    if (m->count == m->capacity) {
        size_t nc = m->capacity ? m->capacity * 2 : 8;
        kv_pair *tmp = realloc(m->items, nc * sizeof(kv_pair));
        if (!tmp) return -1;
        m->items = tmp;
        m->capacity = nc;
    }
    m->items[m->count].key = strdup(key);
    m->items[m->count].value = strdup(value);
    if (!m->items[m->count].key || !m->items[m->count].value) return -1;
    m->count++;
    return 0;
}

// Load DB from DB_PATH in-memory map in key=value format (one per line)
static int load_db(kv_map *m) {
    FILE *f = fopen(DB_PATH, "r");
    if (!f) {
        if (errno == ENOENT) return 0; /* empty DB ok */
        perror("fopen db");
        return -1;
    }
    char *line = NULL;
    size_t len = 0;
    while (getline(&line, &len, f) > 0) {
        /* strip newline */
        char *nl = strchr(line, '\n');
        if (nl) *nl = '\0';
        char *eq = strchr(line, '=');
        if (!eq) continue;
        *eq = '\0';
        char *key = line;
        char *value = eq + 1;
        if (kv_map_set(m, key, value) != 0) {
            free(line);
            fclose(f);
            return -1;
        }
    }
    free(line);
    fclose(f);
    return 0;
}

// Method to persist in-memory map to DB_PATH using a temp file
static int persist_db(kv_map *m) {
    int fd = open(DB_TMP_PATH, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        perror("open tmp db");
        return -1;
    }
    for (size_t i = 0; i < m->count; ++i) {
        size_t needed = strlen(m->items[i].key) + 1 + strlen(m->items[i].value) + 1;
        char *buf = malloc(needed + 1);
        if (!buf) { close(fd); return -1; }
        snprintf(buf, needed + 1, "%s=%s\n", m->items[i].key, m->items[i].value);
        if (safe_write_all(fd, buf, strlen(buf)) != (ssize_t)strlen(buf)) {
            perror("write tmp db");
            free(buf);
            close(fd);
            return -1;
        }
        free(buf);
    }
    if (fsync(fd) != 0) {
        perror("fsync tmp db");
        close(fd);
        return -1;
    }
    if (close(fd) != 0) {
        perror("close tmp db");
        return -1;
    }
    /* atomic replace */
    if (rename(DB_TMP_PATH, DB_PATH) != 0) {
        perror("rename tmp->db");
        return -1;
    }
    return 0;
}

/* Apply a single SET operation to the in-memory map
   op_line is expected like: "SET <key> <value...>"
   We parse the first token (SET), the next token (key), and the rest is value. */
static int apply_set_op_to_map(kv_map *map, const char *op_line) {
    const char *p = op_line;
    /* skip "SET " */
    while (*p && *p != ' ') p++;
    if (!*p) return -1;
    while (*p == ' ') p++;
    /* read key */
    const char *key_start = p;
    while (*p && *p != ' ') p++;
    if (p == key_start) return -1;
    size_t key_len = (size_t)(p - key_start);
    char *key = malloc(key_len + 1);
    if (!key) return -1;
    memcpy(key, key_start, key_len);
    key[key_len] = '\0';
    while (*p == ' ') p++;
    const char *value_start = p;
    if (!*value_start) {
        free(key);
        return -1;
    }
    char *value = strdup(value_start);
    if (!value) { free(key); return -1; }
    int rc = kv_map_set(map, key, value);
    free(key);
    free(value);
    return rc;
}

/* Parse WAL and apply committed transactions to DB. After successful apply, the WAL is truncated. */
static int recover_and_apply_wal(void) {
    FILE *f = fopen(WAL_PATH, "r");
    if (!f) {
        if (errno == ENOENT) {
            printf("No WAL found. Nothing to recover.\n");
            return 0;
        }
        perror("fopen wal");
        return -1;
    }
    char *line = NULL;
    size_t len = 0;

    kv_map db;
    kv_map_init(&db);
    if (load_db(&db) != 0) {
        free(line);
        fclose(f);
        kv_map_free(&db);
        return -1;
    }

    /* We'll collect operations for the current transaction as lines in memory. */
    char **ops = NULL;
    size_t ops_count = 0;
    size_t ops_cap = 0;
    char current_txid[128] = {0};
    bool in_tx = false;

    while (getline(&line, &len, f) > 0) {
        /* trim newline */
        char *nl = strchr(line, '\n');
        if (nl) *nl = '\0';
        if (strncmp(line, "TX ", 3) == 0) {
            /* TX <id> BEGIN  OR  TX <id> COMMIT */
            char typebuf[16];
            char txidbuf[96];
            if (sscanf(line, "TX %95s %15s", txidbuf, typebuf) >= 2) {
                if (strcmp(typebuf, "BEGIN") == 0) {
                    /* start collecting */
                    in_tx = true;
                    strncpy(current_txid, txidbuf, sizeof(current_txid) - 1);
                    /* free previous ops if any (shouldn't exist) */
                    for (size_t i = 0; i < ops_count; ++i) free(ops[i]);
                    ops_count = 0;
                } else if (strcmp(typebuf, "COMMIT") == 0) {
                    /* apply collected ops for current_txid */
                    if (in_tx && strcmp(current_txid, txidbuf) == 0) {
                        printf("Recover: applying TX %s with %zu ops\n", txidbuf, ops_count);
                        for (size_t i = 0; i < ops_count; ++i) {
                            if (strncmp(ops[i], "SET ", 4) == 0) {
                                if (apply_set_op_to_map(&db, ops[i]) != 0) {
                                    fprintf(stderr, "Failed to apply op: %s\n", ops[i]);
                                }
                            } else {
                                fprintf(stderr, "Unknown op ignored during recovery: %s\n", ops[i]);
                            }
                            free(ops[i]);
                        }
                        ops_count = 0;
                        in_tx = false;
                        current_txid[0] = '\0';
                    } else {
                        /* COMMIT without matching BEGIN — ignore */
                        fprintf(stderr, "Ignoring COMMIT with no matching BEGIN: %s\n", line);
                    }
                } else {
                    /* unknown TX type */
                }
            }
        } else {
            /* operation line; if inside tx collect it, else ignore */
            if (in_tx) {
                if (ops_count == ops_cap) {
                    size_t nc = ops_cap ? ops_cap * 2 : 8;
                    char **tmp = realloc(ops, nc * sizeof(char *));
                    if (!tmp) { perror("realloc ops"); free(line); fclose(f); kv_map_free(&db); return -1; }
                    ops = tmp;
                    ops_cap = nc;
                }
                ops[ops_count++] = strdup(line);
            } else {
                /* stray operation outside tx -> ignore */
            }
        }
    }

    /* Free op buffers if any (partial/uncommitted txs are ignored) */
    for (size_t i = 0; i < ops_count; ++i) free(ops[i]);
    free(ops);
    free(line);
    fclose(f);

    /* Persist the DB (overwrite with applied state) */
    if (persist_db(&db) != 0) {
        fprintf(stderr, "Failed to persist DB during recovery\n");
        kv_map_free(&db);
        return -1;
    }

    kv_map_free(&db);

    /* Truncate WAL since we've applied committed transactions (simple checkpoint) */
    int wfd = open(WAL_PATH, O_WRONLY | O_TRUNC);
    if (wfd < 0) {
        perror("open wal truncate");
        /* Not critical for demo: return success but warn */
        fprintf(stderr, "Warning: could not truncate WAL. Manual cleanup needed.\n");
        return 0;
    }
    close(wfd);
    printf("Recovery complete. WAL truncated.\n");
    return 0;
}

/* Perform a simple transaction: write to WAL, fsync depending on flag, then apply (unless simulate_crash) */
static int do_transaction(const char *key, const char *value, bool wal_fsync, bool simulate_crash_after_wal) {
    char txid[64];
    snprintf(txid, sizeof(txid), "%lld-%d", (long long)time(NULL), (int)getpid());

    char buf[4096];
    snprintf(buf, sizeof(buf), "TX %s BEGIN", txid);
    if (append_line_to_file(WAL_PATH, buf, wal_fsync) != 0) return -1;

    snprintf(buf, sizeof(buf), "SET %s %s", key, value);
    if (append_line_to_file(WAL_PATH, buf, wal_fsync) != 0) return -1;

    snprintf(buf, sizeof(buf), "TX %s COMMIT", txid);
    if (append_line_to_file(WAL_PATH, buf, wal_fsync) != 0) return -1;

    printf("Transaction %s appended to WAL (fsync=%s)\n", txid, wal_fsync ? "ON" : "OFF");

    if (simulate_crash_after_wal) {
        printf("Simulating crash now (exiting before applying to DB)...\n");
        _exit(1); /* abrupt exit simulating crash */
    }

    /* Apply by invoking recovery/apply routine (simpler: reuse recover) */
    if (recover_and_apply_wal() != 0) {
        fprintf(stderr, "Failed to apply WAL after commit\n");
        return -1;
    }
    printf("Transaction %s applied to DB and WAL cleaned up.\n", txid);
    return 0;
}

/* show wal and db */
static void show_state(void) {
    printf("=== WAL (%s) ===\n", WAL_PATH);
    FILE *wf = fopen(WAL_PATH, "r");
    if (!wf) {
        if (errno == ENOENT) printf("<no wal>\n");
        else perror("fopen wal show");
    } else {
        char *l = NULL; size_t ln = 0;
        while (getline(&l, &ln, wf) > 0) {
            printf("%s", l);
        }
        free(l);
        fclose(wf);
    }
    printf("\n=== DB (%s) ===\n", DB_PATH);
    FILE *df = fopen(DB_PATH, "r");
    if (!df) {
        if (errno == ENOENT) printf("<no db>\n");
        else perror("fopen db show");
    } else {
        char *l = NULL; size_t ln = 0;
        while (getline(&l, &ln, df) > 0) printf("%s", l);
        free(l);
        fclose(df);
    }
}

/* main: parse commands */
int main(int argc, char **argv) {
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <write|write-nosync|crash-after-wal|recover|show> [key] [value]\n", argv[0]);
        return 1;
    }
    const char *cmd = argv[1];
    if (strcmp(cmd, "write") == 0) {
        if (argc < 4) { fprintf(stderr, "write requires key value\n"); return 1; }
        return do_transaction(argv[2], argv[3], true, false) == 0 ? 0 : 1;
    } else if (strcmp(cmd, "write-nosync") == 0) {
        if (argc < 4) { fprintf(stderr, "write-nosync requires key value\n"); return 1; }
        return do_transaction(argv[2], argv[3], false, false) == 0 ? 0 : 1;
    } else if (strcmp(cmd, "crash-after-wal") == 0) {
        if (argc < 4) { fprintf(stderr, "crash-after-wal requires key value\n"); return 1; }
        return do_transaction(argv[2], argv[3], true, true) == 0 ? 0 : 1;
    } else if (strcmp(cmd, "recover") == 0) {
        return recover_and_apply_wal() == 0 ? 0 : 1;
    } else if (strcmp(cmd, "show") == 0) {
        show_state();
        return 0;
    } else {
        fprintf(stderr, "Unknown command: %s\n", cmd);
        return 1;
    }
}
