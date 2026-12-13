package org.streamrune.ecommerce.spring.docs;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Chapter 13's step on the notifications service shows its code as excerpts, not as files: the
 * service is a Quarkus module the reader copies from the repository, which the Spring tutorial's
 * compile and start tests do not build. Each {@code java}, {@code kotlin} and {@code properties}
 * block of that step is therefore held to the module's sources: its lines, without their
 * indentation and with blank lines left out, are lines of one source file of {@code
 * notifications-service/} in a row. A block whose introducing line names {@code
 * settings.gradle.kts} is the reader's settings file, not the module's, and is left out.
 *
 * <p>The copied module's build file reads properties the root build hands it ({@code
 * rootProject.extra["..."]}). The reader's root build is chapter 1's listing, so each of them is
 * set there; a property it does not set fails the reader's whole Gradle build, every task of it.
 */
class TutorialNotificationsServiceTest {

  private static final Path CHAPTER = Path.of("../docs/tutorial/13-inventory-outbox.md");

  private static final Path MODULE = Path.of("../notifications-service");

  private static final Path CHAPTER_ONE = Path.of("../docs/tutorial/01-project-setup.md");

  private static final String ROOT_BUILD_INTRO = "Replace `build.gradle.kts` at the root:";

  private static final Pattern EXTRA_READ =
      Pattern.compile("rootProject\\.extra\\[\"([^\"]+)\"\\]");

  private static final List<String> LANGUAGES = List.of("java", "kotlin", "properties");

  @Test
  void everyCodeBlockOfTheStepIsAnExcerptOfTheModulesSources() throws IOException {
    Map<Path, List<String>> sources = new java.util.LinkedHashMap<>();
    for (Path file : sourceFiles()) {
      sources.put(file, stripped(Files.readAllLines(file)));
    }

    List<Block> blocks = blocksOfTheStep();
    List<String> problems = new ArrayList<>();
    for (Block block : blocks) {
      List<String> excerpt = stripped(block.lines());
      boolean found =
          sources.values().stream()
              .anyMatch(file -> Collections.indexOfSubList(file, excerpt) >= 0);
      if (!found) {
        problems.add(
            CHAPTER.getFileName()
                + ":"
                + block.line()
                + " is not, line for line, a part of a file of notifications-service/");
      }
    }

    assertThat(sources).as("source files of notifications-service").hasSizeGreaterThan(5);
    assertThat(blocks).as("code blocks of the step").hasSizeGreaterThanOrEqualTo(6);
    assertThat(problems).as("excerpts that are not the module's code").isEmpty();
  }

  @Test
  void everyRootPropertyTheModuleReadsIsSetByTheReadersRootBuild() throws IOException {
    List<String> reads = new ArrayList<>();
    Matcher read = EXTRA_READ.matcher(Files.readString(MODULE.resolve("build.gradle.kts")));
    while (read.find()) {
      reads.add(read.group(1));
    }
    List<String> rootBuild = rootBuildListing();

    assertThat(reads)
        .as("root properties notifications-service/build.gradle.kts reads")
        .isNotEmpty();
    assertThat(rootBuild).as("chapter 1's root build listing").isNotEmpty();
    assertThat(reads)
        .as("properties the module reads that chapter 1's root build does not set")
        .allSatisfy(
            key ->
                assertThat(rootBuild)
                    .anyMatch(line -> line.strip().startsWith("extra[\"" + key + "\"] =")));
  }

  /** The block after chapter 1's line that introduces the root build file. */
  private static List<String> rootBuildListing() throws IOException {
    List<String> lines = Files.readAllLines(CHAPTER_ONE);
    int intro = indexOf(lines, ROOT_BUILD_INTRO);
    List<String> block = new ArrayList<>();
    if (intro < 0) {
      return block;
    }
    int open = intro + 1;
    while (open < lines.size() && !lines.get(open).strip().startsWith("```")) {
      open++;
    }
    for (int i = open + 1; i < lines.size() && !lines.get(i).strip().startsWith("```"); i++) {
      block.add(lines.get(i));
    }
    return block;
  }

  /** The step's code blocks, from its heading to the next step's. */
  private static List<Block> blocksOfTheStep() throws IOException {
    List<String> lines = Files.readAllLines(CHAPTER);
    int start = indexOf(lines, "### Step 5:");
    int end = indexOf(lines, "### Step 6:");
    assertThat(start).as("the heading of Step 5").isNotNegative();
    assertThat(end).as("the heading of Step 6").isGreaterThan(start);

    List<Block> blocks = new ArrayList<>();
    String intro = "";
    for (int i = start; i < end; i++) {
      String line = lines.get(i).strip();
      if (!line.startsWith("```")) {
        if (!line.isEmpty()) {
          intro = line;
        }
        continue;
      }
      String language = line.substring(3).strip();
      List<String> block = new ArrayList<>();
      int j = i + 1;
      while (j < end && !lines.get(j).strip().startsWith("```")) {
        block.add(lines.get(j));
        j++;
      }
      if (LANGUAGES.contains(language) && !intro.contains("`settings.gradle.kts`")) {
        blocks.add(new Block(i + 2, block));
      }
      i = j;
    }
    return blocks;
  }

  private static int indexOf(List<String> lines, String prefix) {
    for (int i = 0; i < lines.size(); i++) {
      if (lines.get(i).startsWith(prefix)) {
        return i;
      }
    }
    return -1;
  }

  /** The module's build file, configuration and Java sources, without what a build writes. */
  private static List<Path> sourceFiles() throws IOException {
    List<Path> files = new ArrayList<>(List.of(MODULE.resolve("build.gradle.kts")));
    try (Stream<Path> walk = Files.walk(MODULE.resolve("src/main"))) {
      walk.filter(Files::isRegularFile)
          .filter(p -> p.toString().endsWith(".java") || p.toString().endsWith(".properties"))
          .sorted()
          .forEach(files::add);
    }
    return files;
  }

  /** The lines without their indentation, blank lines left out. */
  private static List<String> stripped(List<String> lines) {
    return lines.stream().map(String::strip).filter(line -> !line.isEmpty()).toList();
  }

  private record Block(int line, List<String> lines) {}
}
