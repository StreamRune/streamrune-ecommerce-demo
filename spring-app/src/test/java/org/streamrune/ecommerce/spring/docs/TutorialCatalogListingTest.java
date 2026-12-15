package org.streamrune.ecommerce.spring.docs;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Chapter 1 lists the demo's version catalog, {@code gradle/libs.versions.toml}, as the reader
 * creates it: the whole file, since the build files of every later chapter name its aliases and a
 * reader who builds the tutorial from its text has no other copy. This test holds the listing to
 * the file, line for line, so a version bump or a new alias in the catalog fails here until the
 * chapter follows it.
 */
class TutorialCatalogListingTest {

  private static final Path CHAPTER = Path.of("../docs/tutorial/01-project-setup.md");

  private static final Path CATALOG = Path.of("../gradle/libs.versions.toml");

  private static final String INTRO = "Create `gradle/libs.versions.toml` with the demo's complete";

  @Test
  void theCatalogListingIsTheWholeCatalog() throws Exception {
    assertThat(listingAfter(INTRO))
        .as("chapter 1's listing of gradle/libs.versions.toml")
        .isEqualTo(Files.readAllLines(CATALOG));
  }

  /** The lines of the first fenced block after the line that starts with {@code intro}. */
  private static List<String> listingAfter(String intro) throws IOException {
    List<String> lines = Files.readAllLines(CHAPTER);
    int start = -1;
    for (int i = 0; i < lines.size() && start < 0; i++) {
      if (lines.get(i).startsWith(intro)) {
        start = i;
      }
    }
    assertThat(start).as("chapter 1 introduces the listing with: %s", intro).isNotNegative();
    int open = start + 1;
    while (!lines.get(open).startsWith("```")) {
      open++;
    }
    List<String> listing = new ArrayList<>();
    for (int i = open + 1; !lines.get(i).startsWith("```"); i++) {
      listing.add(lines.get(i));
    }
    return listing;
  }
}
