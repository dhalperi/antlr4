import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import org.antlr.v4.runtime.atn.ATN;
import org.antlr.v4.runtime.atn.ATNType;
import org.antlr.v4.runtime.atn.AtomTransition;
import org.antlr.v4.runtime.atn.BasicState;
import org.antlr.v4.runtime.misc.IntervalSet;

/**
 * Minimal reproduction of a data race in the ANTLR 4 Java runtime's ATN.nextTokens(ATNState).
 * Needs only antlr4-runtime on the classpath.
 *
 * <p>ATN.nextTokens(ATNState) computes the lookahead set of a state on first use and caches it in
 * the plain field ATNState.nextTokenWithinRule. The ATN is shared by every parser instance of a
 * grammar, so the first threads to reach a state race on that field. Nothing makes the
 * publication safe: the field is not volatile, no lock is held, and neither IntervalSet nor the
 * ArrayList inside it has final fields. A thread that reads the reference can therefore read the
 * set's contents before the writes that filled it are visible, and see a set that is missing its
 * last element, or a null element.
 *
 * <p>The ATN here is one state with two outgoing token transitions, on token types 1 and 3, so
 * the lookahead set is {1, 3}. Every trial clears the cached set and lets all threads call
 * nextTokens. A thread counts a failure when the set it gets back does not contain 3, does not
 * contain 1, has the wrong size, or throws.
 *
 * <p>Before calling nextTokens each thread publishes a small object it has just allocated and
 * reads the other threads' objects. That puts the set the thread builds next on a cache line
 * other cores are reading, which is what happens in a real parser whose threads are also filling
 * the shared DFA. Without it (third argument 0) the race did not show in a million trials.
 *
 * <p>Observed on aarch64 (Graviton2, JDK 25): tens to hundreds of failing trials per million,
 * in about two seconds. Not observed on x86, whose stores become visible in program order.
 *
 * <p>Usage: java -cp antlr4-runtime.jar:. NextTokensRace [threads] [trials] [bait 1|0]
 */
public class NextTokensRace {
  private static volatile int go;

  public static void main(String[] args) throws Exception {
    int threads =
        args.length > 0
            ? Integer.parseInt(args[0])
            : Math.max(2, Runtime.getRuntime().availableProcessors() - 2);
    int trials = args.length > 1 ? Integer.parseInt(args[1]) : 2_000_000;

    ATN atn = new ATN(ATNType.PARSER, 3);
    BasicState s = new BasicState();
    BasicState target = new BasicState();
    atn.addState(s);
    atn.addState(target);
    s.addTransition(new AtomTransition(target, 1));
    s.addTransition(new AtomTransition(target, 3));

    AtomicInteger done = new AtomicInteger();
    AtomicLong missing3 = new AtomicLong();
    AtomicLong missing1 = new AtomicLong();
    AtomicLong wrongSize = new AtomicLong();
    AtomicLong threw = new AtomicLong();
    // Third argument: 0 disables the shared-cache-line setup described in the worker loop.
    boolean useBait = args.length <= 2 || !args[2].equals("0");
    java.util.concurrent.atomic.AtomicReferenceArray<long[]> bait =
        useBait ? new java.util.concurrent.atomic.AtomicReferenceArray<>(threads) : null;
    AtomicLong sink = new AtomicLong();
    int[] spins = new int[threads];
    for (int i = 0; i < threads; i++) {
      spins[i] = i % 8; // stagger the threads' arrival at nextTokens by a few tens of nanoseconds
    }
    for (int i = 0; i < threads; i++) {
      int idx = i;
      Thread t =
          new Thread(
              () -> {
                int seen = 0;
                while (true) {
                  while (go == seen) {
                    Thread.onSpinWait();
                  }
                  seen = go;
                  if (seen < 0) {
                    return;
                  }
                  try {
                    if (bait != null) {
                      // Publish a small object allocated just before the lookahead set, then read
                      // the other threads' objects for a moment. The set this thread is about to
                      // build is allocated next to its own published object, on a cache line the
                      // other cores are reading.
                      long[] mine = new long[1];
                      bait.set(idx, mine);
                      long sum = 0;
                      for (int r = 0; r < spins[idx]; r++) {
                        for (int k = 0; k < threads; k++) {
                          long[] other = bait.get(k);
                          if (other != null) {
                            sum += other[0];
                          }
                        }
                      }
                      sink.lazySet(sum);
                    }
                    IntervalSet set = atn.nextTokens(s);
                    // What a parser does next: ask whether the lookahead token is in the set.
                    if (!set.contains(3)) {
                      missing3.incrementAndGet();
                    } else if (!set.contains(1)) {
                      missing1.incrementAndGet();
                    } else if (set.size() != 2) {
                      wrongSize.incrementAndGet();
                    }
                  } catch (RuntimeException e) {
                    if (threw.incrementAndGet() == 1) {
                      e.printStackTrace();
                    }
                  } finally {
                    done.incrementAndGet();
                  }
                }
              });
      t.setDaemon(true);
      t.start();
    }

    long start = System.nanoTime();
    int badTrials = 0;
    long before = 0;
    for (int trial = 1; trial <= trials; trial++) {
      s.nextTokenWithinRule = null; // back to the state of a freshly loaded grammar
      done.set(0);
      go = trial;
      while (done.get() < threads) {
        Thread.onSpinWait();
      }
      long now = missing3.get() + missing1.get() + wrongSize.get() + threw.get();
      if (now != before) {
        badTrials++;
        before = now;
      }
    }
    go = -1;
    System.out.printf(
        "%s %s: threads=%d trials=%d badTrials=%d missing3=%d missing1=%d wrongSize=%d threw=%d (%.1fs)%n",
        System.getProperty("os.arch"),
        System.getProperty("java.version"),
        threads,
        trials,
        badTrials,
        missing3.get(),
        missing1.get(),
        wrongSize.get(),
        threw.get(),
        (System.nanoTime() - start) / 1e9);
    System.exit(badTrials == 0 ? 0 : 1);
  }
}
