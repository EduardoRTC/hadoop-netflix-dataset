import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;

public class NetflixAnalysisMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    private final static IntWritable one = new IntWritable(1);
    private Text word = new Text();
    private MultipleOutputs<Text, IntWritable> multipleOutputs;
    
    // Stopwords em português e inglês
    private static final Set<String> STOPWORDS = new HashSet<>(Arrays.asList(
        // Português
        "a", "o", "e", "de", "da", "do", "em", "um", "uma", "os", "as", "dos", "das",
        "para", "por", "com", "sem", "sob", "sobre", "ao", "aos", "à", "às", "no", "na",
        "nos", "nas", "pelo", "pela", "pelos", "pelas", "ou", "mas", "que", "se", "não",
        "como", "quando", "mais", "muito", "já", "também", "só", "ainda", "ser", "está",
        // Inglês
        "the", "a", "an", "and", "or", "but", "in", "on", "at", "to", "for", "of", "with",
        "by", "from", "up", "about", "into", "through", "during", "before", "after", "above",
        "below", "between", "under", "again", "further", "then", "once", "here", "there",
        "when", "where", "why", "how", "all", "both", "each", "few", "more", "most", "other",
        "some", "such", "no", "nor", "not", "only", "own", "same", "so", "than", "too", "very",
        "can", "will", "just", "should", "now", "is", "are", "was", "were", "been", "being",
        "have", "has", "had", "having", "do", "does", "did", "doing", "am", "this", "that",
        "these", "those", "i", "you", "he", "she", "it", "we", "they", "them", "their", "what",
        "which", "who", "whom", "whose", "if", "because", "as", "until", "while", "his", "her",
        "its", "our", "your", "s", "t", "d", "m", "ve", "ll", "re"
    ));
    
    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        multipleOutputs = new MultipleOutputs<>(context);
    }

    @Override
    public void map(LongWritable key, Text value, Context context) 
            throws IOException, InterruptedException {
        
        // Skip header
        if (key.get() == 0) {
            return;
        }
        
        String line = value.toString();
        String[] fields = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
        
        // Assumindo que a descrição está na última coluna
        if (fields.length < 12) {
            return;
        }
        
        String title = fields[2].replaceAll("\"", "").trim();
        String description = fields[11].replaceAll("\"", "").trim();
        
        if (description.isEmpty() || description.equalsIgnoreCase("null")) {
            return;
        }
        
        // Normalização: converter para minúsculas e remover pontuações
        String normalizedDescription = description.toLowerCase()
            .replaceAll("[^a-z0-9\\s]", " ")  // Remove pontuações e caracteres especiais
            .replaceAll("\\s+", " ")           // Remove espaços múltiplos
            .trim();
        
        // Salvar texto normalizado (formato: titulo<TAB>descricao_normalizada)
        multipleOutputs.write("normalized", new Text(title), new Text(normalizedDescription));
        
        String[] words = normalizedDescription.split("\\s+");
        int wordCount = 0;
        
        // Contar palavras (excluindo stopwords)
        for (String w : words) {
            w = w.trim();
            if (!w.isEmpty() && w.length() > 1 && !STOPWORDS.contains(w)) {
                word.set(w);
                context.write(word, one);
                wordCount++;
            }
        }
        
        // Salvar comprimento da descrição
        if (wordCount > 0) {
            multipleOutputs.write("lengths", 
                new Text(title), 
                new IntWritable(wordCount));
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        multipleOutputs.close();
    }
}