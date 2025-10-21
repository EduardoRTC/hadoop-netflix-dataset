import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class NetflixAnalysisDriver {

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: NetflixAnalysisDriver <input path> <output path>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();
        
        // Delete output directory if it exists
        Path outputPath = new Path(args[1]);
        FileSystem fsTemp = FileSystem.get(conf);
        if (fsTemp.exists(outputPath)) {
            System.out.println("Deleting existing output directory: " + outputPath);
            fsTemp.delete(outputPath, true);
        }
        
        Job job = Job.getInstance(conf, "Netflix Description Analysis");
        job.setJarByClass(NetflixAnalysisDriver.class);
        job.setMapperClass(NetflixAnalysisMapper.class);
        job.setReducerClass(NetflixAnalysisReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        MultipleOutputs.addNamedOutput(job, "lengths", TextOutputFormat.class, Text.class, IntWritable.class);
        MultipleOutputs.addNamedOutput(job, "normalized", TextOutputFormat.class, Text.class, Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        boolean success = job.waitForCompletion(true);

        if (success) {
            // Read outputs and compute results
            FileSystem fs = FileSystem.get(conf);
            Path outputDir = new Path(args[1]);
            
            // List all files in output directory
            System.out.println("Listing output files:");
            org.apache.hadoop.fs.FileStatus[] files = fs.listStatus(outputDir);
            for (org.apache.hadoop.fs.FileStatus file : files) {
                System.out.println("  " + file.getPath().getName());
            }
            
            // Find the actual output files
            Path wordcountPath = null;
            Path lengthsPath = null;
            Path normalizedPath = null;
            
            for (org.apache.hadoop.fs.FileStatus file : files) {
                String name = file.getPath().getName();
                if (name.startsWith("part-r-")) {
                    wordcountPath = file.getPath();
                } else if (name.startsWith("lengths-m-") || name.startsWith("lengths-r-")) {
                    lengthsPath = file.getPath();
                } else if (name.startsWith("normalized-m-") || name.startsWith("normalized-r-")) {
                    normalizedPath = file.getPath();
                }
            }
            
            if (wordcountPath == null) {
                System.err.println("ERROR: No part-r-* file found in output");
                System.exit(1);
            }
            
            System.out.println("Using wordcount file: " + wordcountPath.getName());
            if (lengthsPath != null) {
                System.out.println("Using lengths file: " + lengthsPath.getName());
            }
            if (normalizedPath != null) {
                System.out.println("Using normalized file: " + normalizedPath.getName());
            }

            // Process word counts
            Map<String, Integer> wordCounts = new HashMap<>();
            long totalWords = 0;
            BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(wordcountPath)));
            String line;
            while ((line = br.readLine()) != null) {
                String[] parts = line.split("\t");
                if (parts.length == 2) {
                    String word = parts[0];
                    int count = Integer.parseInt(parts[1]);
                    wordCounts.put(word, count);
                    totalWords += count;
                }
            }
            br.close();

            // Process lengths if file exists
            List<Map.Entry<String, Integer>> lengths = new ArrayList<>();
            int numDescriptions = 0;
            
            if (lengthsPath != null) {
                br = new BufferedReader(new InputStreamReader(fs.open(lengthsPath)));
                while ((line = br.readLine()) != null) {
                    String[] parts = line.split("\t");
                    if (parts.length == 2) {
                        String title = parts[0];
                        int count = Integer.parseInt(parts[1]);
                        lengths.add(new java.util.AbstractMap.SimpleEntry<>(title, count));
                        numDescriptions++;
                    }
                }
                br.close();
            } else {
                System.out.println("Warning: lengths file not found, skipping length analysis");
            }

            // Find max and min description (only if lengths were collected)
            String shortestTitle = "N/A";
            int shortestCount = 0;
            String longestTitle = "N/A";
            int longestCount = 0;
            
            if (!lengths.isEmpty()) {
                Collections.sort(lengths, new Comparator<Map.Entry<String, Integer>>() {
                    @Override
                    public int compare(Map.Entry<String, Integer> e1, Map.Entry<String, Integer> e2) {
                        return Integer.compare(e1.getValue(), e2.getValue());
                    }
                });
                
                shortestTitle = lengths.get(0).getKey();
                shortestCount = lengths.get(0).getValue();
                longestTitle = lengths.get(lengths.size() - 1).getKey();
                longestCount = lengths.get(lengths.size() - 1).getValue();
            }

            // Average words per description
            double average = numDescriptions > 0 ? (double) totalWords / numDescriptions : (wordCounts.size() > 0 ? (double) totalWords / wordCounts.size() : 0);

            // Top 5 most frequent - create a new sorted list
            List<Map.Entry<String, Integer>> sortedWordsMost = new ArrayList<>(wordCounts.entrySet());
            Collections.sort(sortedWordsMost, new Comparator<Map.Entry<String, Integer>>() {
                @Override
                public int compare(Map.Entry<String, Integer> e1, Map.Entry<String, Integer> e2) {
                    return Integer.compare(e2.getValue(), e1.getValue()); // reversed for descending
                }
            });
            List<Map.Entry<String, Integer>> top5Most = sortedWordsMost.subList(0, Math.min(5, sortedWordsMost.size()));

            // Top 5 least frequent - create another new sorted list
            List<Map.Entry<String, Integer>> sortedWordsLeast = new ArrayList<>(wordCounts.entrySet());
            Collections.sort(sortedWordsLeast, new Comparator<Map.Entry<String, Integer>>() {
                @Override
                public int compare(Map.Entry<String, Integer> e1, Map.Entry<String, Integer> e2) {
                    return Integer.compare(e1.getValue(), e2.getValue());
                }
            });
            List<Map.Entry<String, Integer>> top5Least = sortedWordsLeast.subList(0, Math.min(5, sortedWordsLeast.size()));

            // Print results
            System.out.println("==============================================");
            System.out.println("RESULTADOS DA ANÁLISE NETFLIX");
            System.out.println("==============================================");
            
            if (!lengths.isEmpty()) {
                System.out.println("Título com descrição mais longa: " + longestTitle + " (" + longestCount + " palavras)");
                System.out.println("Título com descrição mais curta: " + shortestTitle + " (" + shortestCount + " palavras)");
                System.out.println();
            }
            
            System.out.print("Top 5 palavras mais repetidas: ");
            for (int i = 0; i < top5Most.size(); i++) {
                Map.Entry<String, Integer> entry = top5Most.get(i);
                System.out.print(entry.getKey() + " (" + entry.getValue() + ")");
                if (i < top5Most.size() - 1) {
                    System.out.print(", ");
                }
            }
            System.out.println();
            System.out.println();
            System.out.print("Top 5 palavras menos repetidas: ");
            for (int i = 0; i < top5Least.size(); i++) {
                Map.Entry<String, Integer> entry = top5Least.get(i);
                System.out.print(entry.getKey() + " (" + entry.getValue() + ")");
                if (i < top5Least.size() - 1) {
                    System.out.print(", ");
                }
            }
            System.out.println();
            System.out.println();
            System.out.println("Número total de palavras em todas as descrições: " + totalWords);
            System.out.printf("Média de palavras por descrição: %.2f%n", average);
            System.out.println("==============================================");
            
            // Copy normalized text to local file
            if (normalizedPath != null) {
                System.out.println();
                System.out.println("Copiando arquivo de texto normalizado...");
                Path localNormalizedPath = new Path("/data/netflix_normalized.txt");
                fs.copyToLocalFile(false, normalizedPath, localNormalizedPath);
                System.out.println("✓ Arquivo normalizado salvo em: ./data/netflix_normalized.txt");
            }
        } else {
            System.err.println("Job failed!");
            System.exit(1);
        }
    }
}