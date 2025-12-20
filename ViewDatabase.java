import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

public class ViewDatabase {
    public static void main(String[] args) {
        // 添加SQLite JDBC驱动
        try {
            Class.forName("org.sqlite.JDBC");
        } catch (ClassNotFoundException e) {
            System.out.println("SQLite JDBC驱动未找到: " + e.getMessage());
            return;
        }
        
        String dbPath = "offline/features.db";
        String url = "jdbc:sqlite:" + dbPath;
        
        try {
            // 连接数据库
            Connection conn = DriverManager.getConnection(url);
            Statement stmt = conn.createStatement();
            
            // 查询表结构
            ResultSet rs = stmt.executeQuery("PRAGMA table_info(window_features)");
            System.out.println("\n表结构:");
            System.out.println("列名\t\t数据类型");
            System.out.println("----\t\t------");
            while (rs.next()) {
                String columnName = rs.getString("name");
                String dataType = rs.getString("type");
                System.out.println(columnName + "\t\t" + dataType);
            }
            
            // 查询总记录数
            rs = stmt.executeQuery("SELECT COUNT(*) FROM window_features");
            if (rs.next()) {
                int count = rs.getInt(1);
                System.out.println("总记录数: " + count);
            }
            
            // 查询最近的5条记录
            rs = stmt.executeQuery("SELECT symbol, window_start, window_end, total_order_count, total_trade_count, order_fill_rate, predicted_trend, actual_trend, is_prediction_correct FROM window_features ORDER BY created_at DESC LIMIT 5");
            
            System.out.println("\n最近的5条记录:");
            System.out.println("股票代码\t窗口\t\t\t委托数\t成交数\t成交率\t预测\t实际\t正确");
            System.out.println("-------\t\t----\t\t\t----\t----\t----\t----\t----\t----");
            
            while (rs.next()) {
                String symbol = rs.getString("symbol");
                String windowStart = rs.getString("window_start");
                String windowEnd = rs.getString("window_end");
                int orders = rs.getInt("total_order_count");
                int trades = rs.getInt("total_trade_count");
                double fillRate = rs.getDouble("order_fill_rate");
                String predicted = rs.getString("predicted_trend");
                String actual = rs.getString("actual_trend");
                boolean correct = rs.getInt("is_prediction_correct") == 1;
                
                System.out.printf("%s\t%s~%s\t%d\t%d\t%.2f%%\t%s\t%s\t%s\n",
                    symbol, windowStart, windowEnd, orders, trades, fillRate * 100,
                    predicted, actual, correct ? "是" : "否");
            }
            
            rs.close();
            stmt.close();
            conn.close();
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}