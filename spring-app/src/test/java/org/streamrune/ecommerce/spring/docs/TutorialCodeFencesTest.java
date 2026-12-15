package org.streamrune.ecommerce.spring.docs;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Every fenced code block of the tutorial opens and closes where a Markdown renderer sees it. A
 * line that starts with three backticks opens a block when it carries at most a language name, and
 * closes the open block only when it is the three backticks alone: text after a closing fence turns
 * the fence into a line of the block, which then swallows the prose and the listings after it. The
 * tests that read listings find their blocks by the same lines, so a broken fence would hide a
 * listing from them too.
 */
class TutorialCodeFencesTest {

  private static final Path TUTORIAL = Path.of("../docs/tutorial");

  private static final String FENCE = "```";

  private static final Pattern OPENING = Pattern.compile("```[A-Za-z0-9+-]*");

  @Test
  void everyCodeFenceOfTheTutorialOpensAndClosesABlock() throws IOException {
    List<String> problems = new ArrayList<>();
    for (Path chapter : chapters()) {
      List<String> lines = Files.readAllLines(chapter);
      int openedAt = 0;
      for (int i = 0; i < lines.size(); i++) {
        String line = lines.get(i).strip();
        if (!line.startsWith(FENCE)) {
          continue;
        }
        String where = chapter.getFileName() + ":" + (i + 1);
        if (openedAt > 0) {
          if (!line.equals(FENCE)) {
            problems.add(where + " closes the block of line " + openedAt + " with text after it");
          }
          openedAt = 0;
        } else {
          if (!OPENING.matcher(line).matches()) {
            problems.add(where + " opens a block with more than a language name");
          }
          openedAt = i + 1;
        }
      }
      if (openedAt > 0) {
        problems.add(chapter.getFileName() + ":" + openedAt + " opens a block that never closes");
      }
    }

    assertThat(chapters()).as("chapters of the tutorial").hasSize(17);
    assertThat(problems).as("code fences that do not open or close a block").isEmpty();
  }

  private static List<Path> chapters() throws IOException {
    try (Stream<Path> files = Files.list(TUTORIAL)) {
      return files.filter(p -> p.toString().endsWith(".md")).sorted().toList();
    }
  }
}
