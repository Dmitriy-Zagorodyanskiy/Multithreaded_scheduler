import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Scheduler {

    enum Priority { LOW, NORMAL, HIGH, CRITICAL }
    enum Status   { PENDING, RUNNING, DONE, FAILED, CANCELLED }

    static class Task implements Comparable<Task> {
        static final AtomicInteger counter = new AtomicInteger();

        final int    id       = counter.incrementAndGet();
        final String name;
        final Priority priority;
        final Runnable action;
        volatile Status status = Status.PENDING;
        volatile long   durationMs;
        volatile String error;

        Task(String name, Priority priority, Runnable action) {
            this.name     = name;
            this.priority = priority;
            this.action   = action;
        }

        @Override public int compareTo(Task o) {
            return Integer.compare(o.priority.ordinal(), this.priority.ordinal());
        }

        @Override public String toString() {
            String extra = switch (status) {
                case DONE      -> durationMs + "мс";
                case FAILED    -> "ПОМИЛКА: " + error;
                default        -> "";
            };
            return String.format("#%-3d %-22s [%-8s] %-9s %s",
                    id, name, priority, status, extra);
        }
    }

    static final PriorityBlockingQueue<Task> queue      = new PriorityBlockingQueue<>();
    static final List<Task>                 history     = new CopyOnWriteArrayList<>();
    static final List<Thread>               workers     = new ArrayList<>();
    static volatile boolean                 running     = true;
    static volatile int                     workerCount = 2;

    static void startWorkers(int from, int to) {
        for (int i = from; i <= to; i++) {
            final int wid = i;
            Thread t = new Thread(() -> {
                while (running || !queue.isEmpty()) {
                    Task task = queue.poll();
                    if (task == null) {
                        try { Thread.sleep(50); } catch (InterruptedException e) { break; }
                        continue;
                    }
                    if (task.status == Status.CANCELLED) { history.add(task); continue; }

                    task.status = Status.RUNNING;
                    System.out.printf("  ▶  Воркер-%d запустив: %s%n", wid, task.name);
                    long t0 = System.currentTimeMillis();
                    try {
                        task.action.run();
                        task.durationMs = System.currentTimeMillis() - t0;
                        task.status = Status.DONE;
                        System.out.printf("  ✓  Воркер-%d завершив: %s (%dмс)%n", wid, task.name, task.durationMs);
                    } catch (Exception ex) {
                        task.durationMs = System.currentTimeMillis() - t0;
                        task.error  = ex.getMessage();
                        task.status = Status.FAILED;
                        System.out.printf("  ✗  Воркер-%d помилка:  %s — %s%n", wid, task.name, ex.getMessage());
                    }
                    history.add(task);
                }
            }, "worker-" + wid);
            t.setDaemon(true);
            workers.add(t);
            t.start();
        }
    }

    public static void main(String[] args) throws Exception {
        startWorkers(1, workerCount);
        Scanner sc = new Scanner(System.in, "UTF-8");
        printHelp();

        while (true) {
            System.out.print("\n> ");
            if (!sc.hasNextLine()) break;
            String line = sc.nextLine().trim();
            if (line.isBlank()) continue;
            String[] parts = line.split("\\s+", 3);
            String cmd = parts[0].toLowerCase();

            switch (cmd) {

                case "add" -> {
                    if (parts.length < 2) { System.out.println("  Використання: add <назва> [LOW|NORMAL|HIGH|CRITICAL] [мс]"); break; }
                    String taskName = parts[1];
                    Priority p   = Priority.NORMAL;
                    long     dur = 800;
                    if (parts.length == 3) {
                        String[] rest = parts[2].split("\\s+");
                        p = parsePriority(rest[0]);
                        if (rest.length >= 2) try { dur = Long.parseLong(rest[1]); } catch (NumberFormatException ignored) {}
                        else                  try { dur = Long.parseLong(rest[0]); } catch (NumberFormatException ignored) {}
                    }
                    final long finalDur = dur;
                    Task t = new Task(taskName, p, () -> {
                        try { Thread.sleep(finalDur); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    });
                    queue.add(t);
                    System.out.printf("  Задачу додано: %s%n", t);
                }

                case "addfail" -> {
                    String taskName = parts.length >= 2 ? parts[1] : "fail-task";
                    Task t = new Task(taskName, Priority.NORMAL, () -> {
                        try { Thread.sleep(300); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                        throw new RuntimeException("Симульована помилка виконання");
                    });
                    queue.add(t);
                    System.out.printf("  Задачу (з помилкою) додано: %s%n", t);
                }

                case "cancel" -> {
                    if (parts.length < 2) { System.out.println("  Використання: cancel <id>"); break; }
                    int id = Integer.parseInt(parts[1]);
                    queue.stream().filter(t -> t.id == id).findFirst().ifPresentOrElse(
                        t -> { t.status = Status.CANCELLED; System.out.println("  Скасовано: " + t.name); },
                        ()  -> System.out.println("  Задача #" + id + " не знайдена в черзі")
                    );
                }

                case "queue" -> {
                    if (queue.isEmpty()) { System.out.println("  Черга порожня"); break; }
                    System.out.println("  ┌─ Черга (" + queue.size() + " задач) ─────────────────────────┐");
                    new PriorityQueue<>(queue).forEach(t -> System.out.println("  │  " + t));
                    System.out.println("  └──────────────────────────────────────────────────┘");
                }

                case "history" -> {
                    if (history.isEmpty()) { System.out.println("  Історія порожня"); break; }
                    System.out.println("  ┌─ Історія виконання ─────────────────────────────┐");
                    history.forEach(t -> System.out.println("  │  " + t));
                    System.out.println("  └──────────────────────────────────────────────────┘");
                }

                case "stats" -> {
                    long done     = history.stream().filter(t -> t.status == Status.DONE).count();
                    long failed   = history.stream().filter(t -> t.status == Status.FAILED).count();
                    long canceled = history.stream().filter(t -> t.status == Status.CANCELLED).count();
                    OptionalDouble avg = history.stream().filter(t -> t.status == Status.DONE)
                            .mapToLong(t -> t.durationMs).average();
                    System.out.printf("""
                      Статистика:
                        У черзі      : %d
                        Виконано     : %d
                        Помилки      : %d
                        Скасовано    : %d
                        Воркерів     : %d
                        Середній час : %s мс
                    """, queue.size(), done, failed, canceled, workerCount,
                            avg.isPresent() ? String.format("%.0f", avg.getAsDouble()) : "—");
                }

                case "workers" -> {
                    if (parts.length < 2) { System.out.println("  Поточна кількість воркерів: " + workerCount); break; }
                    int n = Integer.parseInt(parts[1]);
                    if (n < 1 || n > 16) { System.out.println("  Допустимо: 1–16"); break; }
                    if (n > workerCount) {
                        startWorkers(workerCount + 1, n);
                        System.out.printf("  Додано воркерів: %d  (всього: %d)%n", n - workerCount, n);
                    } else {
                        System.out.printf("  Активних воркерів тепер: %d (зайві завершаться після поточної задачі)%n", n);
                    }
                    workerCount = n;
                }

                case "demo" -> {
                    System.out.println("  Завантажую демо-задачі...");
                    Object[][] demo = {
                        {"звіт-про-продажі",  Priority.HIGH,     600L},
                        {"резервна-копія",     Priority.CRITICAL, 900L},
                        {"відправка-email",    Priority.NORMAL,   400L},
                        {"очищення-логів",     Priority.LOW,      300L},
                        {"оновлення-кешу",     Priority.HIGH,     500L},
                        {"аналітика",          Priority.NORMAL,   700L},
                        {"сповіщення",         Priority.LOW,      200L},
                    };
                    for (Object[] d : demo) {
                        final long dur = (Long) d[2];
                        queue.add(new Task((String) d[0], (Priority) d[1], () -> {
                            try { Thread.sleep(dur); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                        }));
                    }
                    System.out.println("  Додано 7 задач різних пріоритетів");
                }

                case "clear" -> {
                    history.clear();
                    System.out.println("  Історію очищено");
                }

                case "help" -> printHelp();

                case "exit", "quit" -> {
                    running = false;
                    System.out.println("  До побачення!");
                    System.exit(0);
                }

                default -> System.out.println("  Невідома команда. Введіть help");
            }
        }
    }

    static Priority parsePriority(String s) {
        return switch (s.toUpperCase()) {
            case "LOW"      -> Priority.LOW;
            case "HIGH"     -> Priority.HIGH;
            case "CRITICAL" -> Priority.CRITICAL;
            default         -> Priority.NORMAL;
        };
    }

    static void printHelp() {
        System.out.println("""
        ╔════════════════════════════════════════════════════════════╗
        ║      Багатопотоковий планувальник задач  (Java)            ║
        ╠════════════════════════════════════════════════════════════╣
        ║  add <назва> [LOW|NORMAL|HIGH|CRITICAL] [мс]               ║
        ║      — додати задачу (за замовч.: NORMAL, 800мс)           ║
        ║  addfail <назва>  — задача яка завершиться з помилкою      ║
        ║  cancel <id>      — скасувати задачу з черги               ║
        ║  queue            — показати чергу                         ║ 
        ║  history          — історія виконаних задач                ║
        ║  stats            — статистика                             ║
        ║  workers [n]      — показати / змінити кількість воркерів  ║
        ║  demo             — додати 7 демо-задач                    ║
        ║  clear            — очистити історію                       ║
        ║  help             — ця довідка                             ║
        ║  exit             — вийти                                  ║
        ╚════════════════════════════════════════════════════════════╝""");
    }
}